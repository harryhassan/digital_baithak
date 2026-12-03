"""Measure DBP chat loss and transfer scenarios, then generate report graphs.

Chat measurements use real localhost ReliableUDPSocket peers with configured
packet loss. Download throughput and crash recovery use controlled per-chunk
service delays so source-count comparisons are repeatable across machines.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
import hashlib
import statistics
import threading
import time
from pathlib import Path
import sys
from typing import Sequence

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from src.chat.chat_manager import ChatManager
from src.membership.peer_table import PeerTable
from src.protocol.constants import ACK_TIMEOUT, CHUNK_SIZE, MAX_RETRIES, REPLICATION_FACTOR
from src.protocol.reliable_udp import ReliableUDPSocket
from src.transfer.fault_handler import DownloadFaultHandler

OUTPUT_DIR = REPOSITORY_ROOT / "docs" / "cn_report" / "graphs"
CHAT_LOSS_RATES = (0.0, 0.05, 0.10, 0.20)
CHAT_MESSAGE_COUNT = 30
DOWNLOAD_SIZE_BYTES = 2 * 1024 * 1024
CHUNK_BYTES = CHUNK_SIZE
SIMULATED_CHUNK_SERVICE_SECONDS = 0.015


@dataclass(frozen=True)
class _Replica:
    peer_id: str
    address: tuple[str, int]


class _RecoveryRegistry:
    def __init__(self, replicas: Sequence[_Replica]) -> None:
        self.replicas = tuple(replicas)

    def get_chunk_holders(self, _file_id: str, _chunk_index: int):
        return self.replicas


def _measure_chat_loss(loss_rate: float) -> tuple[float, float]:
    """Return average successful delivery latency in ms and delivery ratio."""
    sender = ReliableUDPSocket(
        host="127.0.0.1",
        port=0,
        sender_id="CHAT0001",
        ack_timeout=ACK_TIMEOUT,
        max_retries=MAX_RETRIES,
        simulated_loss_rate=loss_rate,
    )
    receiver = ReliableUDPSocket(
        host="127.0.0.1",
        port=0,
        sender_id="CHAT0002",
        ack_timeout=ACK_TIMEOUT,
        max_retries=MAX_RETRIES,
        simulated_loss_rate=loss_rate,
    )
    sender_table = PeerTable()
    receiver_table = PeerTable()
    sender_table.upsert_peer("CHAT0002", "127.0.0.1", receiver.port)
    receiver_table.upsert_peer("CHAT0001", "127.0.0.1", sender.port)
    delivered: dict[int, float] = {}
    condition = threading.Condition()

    def on_delivery(message: dict[str, object]) -> None:
        with condition:
            delivered[int(message["chat_seq"])] = time.perf_counter()
            condition.notify_all()

    chat_sender = ChatManager(sender, sender_table)
    _chat_receiver = ChatManager(receiver, receiver_table, on_message_delivered=on_delivery)
    sent_at: dict[int, float] = {}
    successful_latencies: list[float] = []
    try:
        for sequence in range(1, CHAT_MESSAGE_COUNT + 1):
            sent_at[sequence] = time.perf_counter()
            chat_sender.send_message(f"loss={loss_rate:.0%} message={sequence}")
            deadline = time.monotonic() + ACK_TIMEOUT * (MAX_RETRIES + 1) + 0.5
            with condition:
                while sequence not in delivered:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    condition.wait(timeout=remaining)
                arrival = delivered.get(sequence)
            if arrival is not None:
                successful_latencies.append((arrival - sent_at[sequence]) * 1000.0)
        ratio = len(successful_latencies) / CHAT_MESSAGE_COUNT
        latency = statistics.mean(successful_latencies) if successful_latencies else 0.0
        return latency, ratio
    finally:
        sender.close()
        receiver.close()


def _measure_download_throughput(source_count: int, repeats: int = 3) -> float:
    """Measure chunk-pipeline throughput with serialized source service delays."""
    payload = bytes(range(256)) * (DOWNLOAD_SIZE_BYTES // 256)
    chunks = tuple(
        payload[offset : offset + CHUNK_BYTES]
        for offset in range(0, len(payload), CHUNK_BYTES)
    )
    digests = tuple(hashlib.sha256(chunk).digest() for chunk in chunks)
    durations: list[float] = []
    for _ in range(repeats):
        source_locks = [threading.Lock() for _ in range(source_count)]
        assignment_lock = threading.Lock()
        next_source = 0

        def fetch(index: int) -> bytes:
            nonlocal next_source
            with assignment_lock:
                source_index = next_source % source_count
                next_source += 1
            with source_locks[source_index]:
                time.sleep(SIMULATED_CHUNK_SERVICE_SECONDS)
                chunk = chunks[index]
                if hashlib.sha256(chunk).digest() != digests[index]:
                    raise RuntimeError(f"chunk {index} failed its integrity check")
                return chunk

        start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = {
                executor.submit(fetch, index): index for index in range(len(chunks))
            }
            restored: list[bytes | None] = [None] * len(chunks)
            for future in as_completed(futures):
                restored[futures[future]] = future.result()
        # Re-hash the full input to keep an end-to-end integrity check in the run.
        if any(chunk is None for chunk in restored):
            raise RuntimeError("simulated download ended with a missing chunk")
        if hashlib.sha256(b"".join(chunk for chunk in restored if chunk is not None)).digest() != hashlib.sha256(payload).digest():
            raise RuntimeError("simulated download failed whole-file integrity check")
        durations.append(time.perf_counter() - start)
    median_seconds = statistics.median(durations)
    return DOWNLOAD_SIZE_BYTES / 1_000_000 / median_seconds


def _measure_crash_recovery(trials: int = 20) -> list[float]:
    """Measure fault-handler wakeup plus a surviving source's chunk service."""
    peer2 = _Replica("PEER0002", ("127.0.0.1", 9202))
    peer3 = _Replica("PEER0003", ("127.0.0.1", 9203))
    recovery_ms: list[float] = []
    for _ in range(trials):
        handler = DownloadFaultHandler(_RecoveryRegistry((peer2, peer3)))
        download_id = handler.begin_download("benchmark-file", {0: (peer2, peer3)})
        assigned = handler.next_source(download_id, 0)
        if assigned is None or assigned.peer_id != peer2.peer_id:
            raise RuntimeError("benchmark did not assign the expected initial source")
        crash_detected = threading.Event()
        handler.watch_assignment(download_id, 0, peer2.peer_id, crash_detected.set)
        completed_at: list[float] = []

        def fetch_survivor() -> None:
            if not crash_detected.wait(timeout=1.0):
                raise TimeoutError("fault handler did not wake the assigned request")
            replacement = handler.next_source(download_id, 0)
            if replacement is None or replacement.peer_id != peer3.peer_id:
                raise RuntimeError("fault handler did not choose the surviving replica")
            time.sleep(SIMULATED_CHUNK_SERVICE_SECONDS)
            completed_at.append(time.perf_counter())

        worker = threading.Thread(target=fetch_survivor)
        worker.start()
        crash_at = time.perf_counter()
        handler.on_peer_left(peer2.peer_id)
        worker.join(timeout=2.0)
        handler.finish_download(download_id)
        if worker.is_alive() or not completed_at:
            raise RuntimeError("failover recovery measurement did not complete")
        recovery_ms.append((completed_at[0] - crash_at) * 1000.0)
    return recovery_ms


def _save_chat_graph(latencies: Sequence[float], ratios: Sequence[float]) -> Path:
    labels = [f"{rate:.0%}" for rate in CHAT_LOSS_RATES]
    figure, latency_axis = plt.subplots(figsize=(8, 4.8))
    bars = latency_axis.bar(labels, latencies, color="#3977b8", width=0.58)
    latency_axis.set_xlabel("Simulated UDP packet loss")
    latency_axis.set_ylabel("Mean delivery latency (ms)", color="#24527a")
    latency_axis.set_title("Ordered Group Chat under Packet Loss")
    latency_axis.grid(axis="y", alpha=0.25)
    latency_axis.bar_label(bars, fmt="%.1f", padding=3, fontsize=8)
    ratio_axis = latency_axis.twinx()
    ratio_axis.plot(labels, [ratio * 100 for ratio in ratios], color="#d66b32",
                    marker="o", linewidth=2, label="Delivery ratio")
    ratio_axis.set_ylabel("Delivery ratio (%)", color="#a94e20")
    ratio_axis.set_ylim(0, 105)
    figure.tight_layout()
    target = OUTPUT_DIR / "group_chat_loss.png"
    figure.savefig(target, dpi=160)
    plt.close(figure)
    return target


def _save_throughput_graph(throughputs: Sequence[float]) -> Path:
    labels = ["1 source", "2 sources", "3 sources"]
    figure, axis = plt.subplots(figsize=(8, 4.8))
    bars = axis.bar(labels, throughputs, color=["#78909c", "#4a90a4", "#3977b8"])
    axis.set_ylabel("Throughput (MB/s)")
    axis.set_title(
        "Parallel Chunk Download Throughput\n"
        f"Controlled {SIMULATED_CHUNK_SERVICE_SECONDS * 1000:.0f} ms/source/chunk service delay"
    )
    axis.grid(axis="y", alpha=0.25)
    axis.bar_label(bars, fmt="%.2f", padding=3)
    figure.tight_layout()
    target = OUTPUT_DIR / "download_throughput_sources.png"
    figure.savefig(target, dpi=160)
    plt.close(figure)
    return target


def _save_recovery_graph(recovery_ms: Sequence[float]) -> Path:
    figure, axis = plt.subplots(figsize=(8, 4.8))
    axis.boxplot(recovery_ms, tick_labels=["Peer 2 crash → Peer 3"], showmeans=True)
    axis.set_ylabel("Recovery time (ms)")
    axis.set_title(
        "Mid-Download Peer Crash Failover\n"
        f"Controlled {SIMULATED_CHUNK_SERVICE_SECONDS * 1000:.0f} ms survivor chunk service"
    )
    axis.grid(axis="y", alpha=0.25)
    figure.tight_layout()
    target = OUTPUT_DIR / "peer_crash_failover.png"
    figure.savefig(target, dpi=160)
    plt.close(figure)
    return target


def run_benchmarks() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    print(
        "DBP v1 parameters: "
        f"ACK_TIMEOUT={ACK_TIMEOUT}s, MAX_RETRIES={MAX_RETRIES}, "
        f"CHUNK_SIZE={CHUNK_SIZE} bytes, R={REPLICATION_FACTOR}"
    )
    print(f"Chat workload: {CHAT_MESSAGE_COUNT} messages per loss rate.")
    chat_results = [_measure_chat_loss(rate) for rate in CHAT_LOSS_RATES]
    latency_ms = [result[0] for result in chat_results]
    delivery_ratios = [result[1] for result in chat_results]
    throughput = [_measure_download_throughput(count) for count in (1, 2, 3)]
    failover = _measure_crash_recovery()

    graphs = (
        _save_chat_graph(latency_ms, delivery_ratios),
        _save_throughput_graph(throughput),
        _save_recovery_graph(failover),
    )
    print("Group chat packet-loss measurements:")
    for rate, (latency, ratio) in zip(CHAT_LOSS_RATES, chat_results):
        print(f"  loss={rate:.0%}: latency={latency:.2f} ms, delivery={ratio:.1%}")
    print("Download throughput measurements (controlled-delay model):")
    for sources, rate in zip((1, 2, 3), throughput):
        print(f"  sources={sources}: {rate:.2f} MB/s")
    print(
        "Peer-crash recovery (controlled-delay model): "
        f"median={statistics.median(failover):.2f} ms, "
        f"p95={sorted(failover)[int(0.95 * (len(failover) - 1))]:.2f} ms"
    )
    for graph in graphs:
        print(f"Generated {graph.relative_to(REPOSITORY_ROOT)}")


if __name__ == "__main__":
    run_benchmarks()
