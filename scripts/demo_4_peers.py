"""Run a four-peer DBP v1 chat, replication, download, and crash-failover demo."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import math
from pathlib import Path
import struct
import sys
import tempfile
import threading
import time
from typing import Sequence

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from src.chat.chat_manager import ChatManager
from src.membership.discovery import PeerDiscovery
from src.membership.heartbeat import HeartbeatMonitor
from src.membership.peer_table import PeerInfo, PeerTable
from src.protocol.constants import CHUNK_SIZE, HEADER_SIZE, MAX_UDP_PAYLOAD, MsgType
from src.protocol.packet import Packet
from src.protocol.reliable_udp import ReliableUDPSocket
from src.storage.chunker import FileChunker
from src.storage.manifest import FileManifest, ManifestRegistry
from src.storage.replica_manager import ReplicaManager
from src.transfer.downloader import MultiSourceDownloader
from src.transfer.fault_handler import DownloadFaultHandler

FRAGMENT_HEADER = struct.Struct("!32sI32sI16sHHII")
MAX_FRAGMENT_DATA = MAX_UDP_PAYLOAD - HEADER_SIZE - FRAGMENT_HEADER.size
CHAT_MESSAGES = ("Welcome to Digital Baithak", "Ordered UDP chat", "File transfer starts")


@dataclass
class Peer:
    peer_id: str
    transport: ReliableUDPSocket
    peer_table: PeerTable
    discovery: PeerDiscovery
    heartbeat: HeartbeatMonitor
    registry: ManifestRegistry
    replicas: ReplicaManager
    chat: ChatManager | None = None

    @property
    def address(self) -> tuple[str, int]:
        return ("127.0.0.1", self.transport.port)


class _ByteReassembler:
    """Use FileChunker's verified on-disk reassembler for downloader output."""

    def __init__(self, manifest: FileManifest) -> None:
        self.manifest = manifest

    def reassemble_file(self, chunks: Sequence[bytes]) -> bytes:
        with tempfile.TemporaryDirectory(prefix="dbp-demo-") as temp_dir:
            output = Path(temp_dir) / "verified.bin"
            verified = FileChunker.reassemble_file(
                dict(enumerate(chunks)),
                self.manifest.total_chunks,
                self.manifest.file_sha256,
                str(output),
            )
            if not verified:
                raise RuntimeError("FileChunker rejected the downloaded file")
            return output.read_bytes()


class _PeerRegistryView:
    """Resolve manifest holder IDs to PeerInfo endpoints for the downloader."""

    def __init__(self, registry: ManifestRegistry, peer_table: PeerTable) -> None:
        self._registry = registry
        self._peer_table = peer_table

    def get_manifest(self, file_id: str) -> FileManifest | None:
        return self._registry.get_manifest(file_id)

    def get_chunk_holders(self, file_id: str, chunk_index: int) -> tuple[PeerInfo, ...]:
        peers = []
        for peer_id in self._registry.get_chunk_holders(file_id, chunk_index):
            peer = self._peer_table.get_peer(peer_id)
            if peer is not None and peer.status == "ACTIVE":
                peers.append(peer)
        return tuple(peers)


def _wait_until(predicate, timeout: float, description: str) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise TimeoutError(f"Timed out waiting for {description}")


def _make_file(path: Path, size: int, salt: int) -> tuple[FileManifest, list[bytes]]:
    data = bytes((index * 37 + salt) % 256 for index in range(size))
    path.write_bytes(data)
    file_hash, chunks = FileChunker.split_file(str(path))
    manifest = FileManifest(
        file_id=file_hash,
        filename=path.name,
        file_size=size,
        file_sha256=file_hash,
        total_chunks=len(chunks),
        chunk_hashes=[chunk.sha256 for chunk in chunks],
    )
    return manifest, [chunk.data for chunk in chunks]


def _install_chunk_service(
    peer: Peer,
    *,
    partial_response_sent: threading.Event | None = None,
    release_partial_response: threading.Event | None = None,
) -> None:
    """Serve CHUNK_REQUEST with DBP v1 binary CHUNK_DATA fragments."""

    def serve(packet: Packet, address: tuple[str, int]) -> None:
        try:
            request = packet.json_payload()
            file_id = str(request["file_id"]).lower()
            chunk_index = int(request["chunk_index"])
            chunk = peer.replicas.get_chunk(file_id, chunk_index)
            if chunk is None:
                return
            transfer_id = bytes.fromhex(request["transfer_id"])
            digest = bytes.fromhex(request["chunk_sha256"])
            fragment_count = math.ceil(len(chunk) / MAX_FRAGMENT_DATA)
            for fragment_index in range(fragment_count):
                offset = fragment_index * MAX_FRAGMENT_DATA
                fragment = chunk[offset : offset + MAX_FRAGMENT_DATA]
                envelope = FRAGMENT_HEADER.pack(
                    bytes.fromhex(file_id),
                    chunk_index,
                    digest,
                    len(chunk),
                    transfer_id,
                    fragment_index,
                    fragment_count,
                    offset,
                    len(fragment),
                )
                reply = Packet(
                    msg_type=MsgType.CHUNK_DATA,
                    seq_num=0,
                    sender_id=peer.peer_id,
                    payload=envelope + fragment,
                )
                if partial_response_sent is not None and fragment_index == 0:
                    peer.transport.send_unreliable(reply, address)
                    time.sleep(0.05)
                    partial_response_sent.set()
                    if release_partial_response is not None:
                        release_partial_response.wait(timeout=10.0)
                    if peer.transport._closed:
                        return
                else:
                    peer.transport.send_reliable(reply, address)
        except (KeyError, TypeError, ValueError, OSError, RuntimeError):
            return

    peer.transport.register_handler(MsgType.CHUNK_REQUEST, serve)


def run_demo() -> None:
    peers: dict[str, Peer] = {}
    downloader: MultiSourceDownloader | None = None
    p2_release = threading.Event()
    p2_first_fragment = threading.Event()
    download_result: list[bytes] = []
    download_errors: list[BaseException] = []
    download_thread: threading.Thread | None = None

    try:
        # Bind the requested demo endpoints. A busy port fails with a clear error.
        for index, port in enumerate(range(9001, 9005), start=1):
            peer_id = f"PEER{index:04d}"
            transport = ReliableUDPSocket(
                host="127.0.0.1",
                port=port,
                sender_id=peer_id,
                ack_timeout=0.1,
                max_retries=8,
            )
            table = PeerTable()
            registry = ManifestRegistry()
            replicas = ReplicaManager(transport, table, registry)
            discovery = PeerDiscovery(
                transport,
                table,
                display_name=f"Peer {index}",
                advertise_host="127.0.0.1",
                port_range=(),
            )
            heartbeat = HeartbeatMonitor(
                transport,
                table,
                heartbeat_interval=0.1,
                peer_timeout=0.8,
                sweep_interval=0.1,
            )
            peer = Peer(peer_id, transport, table, discovery, heartbeat, registry, replicas)
            peers[peer_id] = peer
            _install_chunk_service(
                peer,
                partial_response_sent=p2_first_fragment if index == 2 else None,
                release_partial_response=p2_release if index == 2 else None,
            )

        peer1 = peers["PEER0001"]
        for index in (2, 3):
            joining = peers[f"PEER{index:04d}"]
            joining.discovery.discover(
                bootstrap_addr=peer1.address,
                broadcast=False,
                wait_for_bootstrap=True,
            )
        _wait_until(
            lambda: len(peer1.peer_table.get_active_peers()) >= 2,
            3.0,
            "Peers 2 and 3 to join Peer 1",
        )

        with tempfile.TemporaryDirectory(prefix="dbp-demo-files-") as temp_dir:
            temp_path = Path(temp_dir)
            shared_files = (
                _make_file(temp_path / "shared-alpha.bin", 2_250_000, 13),
                _make_file(temp_path / "shared-beta.bin", 2_500_000, 29),
            )
            manifests = [entry[0] for entry in shared_files]
            chunks_by_file = [entry[1] for entry in shared_files]
            for manifest, chunks in zip(manifests, chunks_by_file):
                peer1.replicas.replicate_file(manifest, chunks)
                counts = [
                    peer1.registry.get_chunk_holders(manifest.file_id, chunk_index)
                    for chunk_index in range(manifest.total_chunks)
                ]
                if any(len(holders) < 2 for holders in counts):
                    raise RuntimeError("A shared file chunk has fewer than two replicas")
                if any(set(holders) - {"PEER0001", "PEER0002", "PEER0003"} for holders in counts):
                    raise RuntimeError("A shared file was placed outside Peers 1–3")

            peer4 = peers["PEER0004"]
            peer4.discovery.discover(
                bootstrap_addr=peer1.address,
                broadcast=False,
                wait_for_bootstrap=True,
            )
            _wait_until(
                lambda: all(
                    peer4.peer_table.get_peer(peer_id) is not None
                    for peer_id in ("PEER0001", "PEER0002", "PEER0003")
                ),
                3.0,
                "Peer 4's membership list",
            )
            # The bootstrap reply introduces current peers to Peer 4, while the
            # existing peers do not receive a swarm-wide membership update.
            # Refresh the discovered endpoints into a full mesh for heartbeats.
            for peer in peers.values():
                for other in peers.values():
                    if peer.peer_id != other.peer_id:
                        peer.peer_table.upsert_peer(
                            other.peer_id, "127.0.0.1", other.transport.port,
                            display_name=other.peer_id,
                        )
            # Give Peer 4 authoritative metadata without rebalancing its chunks
            # before the failure demonstration.
            for manifest in manifests:
                announced_manifest = peer1.registry.get_manifest(manifest.file_id)
                if announced_manifest is None:
                    raise RuntimeError(f"Missing registry entry for {manifest.filename}")
                peer1.replicas._send_manifest(announced_manifest, peer4.address)

            delivered: dict[str, list[dict[str, object]]] = {
                peer.peer_id: [] for peer in peers.values()
            }
            for peer in peers.values():
                peer.chat = ChatManager(
                    peer.transport,
                    peer.peer_table,
                    on_message_delivered=lambda message, pid=peer.peer_id: delivered[pid].append(message),
                )
            for message in CHAT_MESSAGES:
                peer1.chat.send_message(message)
                expected_count = CHAT_MESSAGES.index(message) + 1
                _wait_until(
                    lambda count=expected_count: all(
                        len(delivered[peer_id]) >= count
                        for peer_id in ("PEER0002", "PEER0003", "PEER0004")
                    ),
                    4.0,
                    f"ordered delivery of chat message {expected_count}",
                )
            for peer_id in ("PEER0002", "PEER0003", "PEER0004"):
                messages = [entry["message"] for entry in delivered[peer_id]]
                if messages != list(CHAT_MESSAGES):
                    raise RuntimeError(f"{peer_id} did not receive ordered chat: {messages!r}")
            print("Ordered group chat delivered to Peers 2–4.")

            target_manifest = manifests[1]
            source_map = _PeerRegistryView(peer4.registry, peer4.peer_table)
            if not source_map.get_chunk_holders(target_manifest.file_id, 0):
                raw_holders = peer4.registry.get_chunk_holders(target_manifest.file_id, 0)
                known_peers = [peer.peer_id for peer in peer4.peer_table.get_all_peers()]
                raise RuntimeError(
                    f"Peer 4 cannot resolve replica endpoints: holders={raw_holders!r}, "
                    f"known_peers={known_peers!r}"
                )
            fault_handler = DownloadFaultHandler(
                source_map,
                peers["PEER0004"].heartbeat,
                request_timeout=2.5,
            )
            downloader = MultiSourceDownloader(
                peer4.transport,
                source_map,
                _ByteReassembler(target_manifest),
                request_timeout=2.5,
                response_timeout=2.5,
                fault_handler=fault_handler,
            )

            def perform_download() -> None:
                try:
                    download_result.append(downloader.download(target_manifest.file_id))
                except BaseException as exc:
                    download_errors.append(exc)

            download_thread = threading.Thread(
                target=perform_download, name="peer4-download", daemon=True
            )
            download_thread.start()
            if not p2_first_fragment.wait(timeout=8.0):
                if download_errors:
                    raise RuntimeError(
                        f"Peer 4 download stopped before Peer 2 served a chunk: "
                        f"{download_errors[0]}"
                    ) from download_errors[0]
                raise TimeoutError("Peer 2 was not selected as a chunk source")
            print("Peer 2 is serving a chunk; closing its UDP socket mid-transfer.")
            peers["PEER0002"].transport.close()
            p2_release.set()
            peers["PEER0002"].heartbeat.stop()
            download_thread.join(timeout=20.0)
            if download_thread.is_alive():
                raise TimeoutError("Peer 4's download did not finish after failover")
            if download_errors:
                raise RuntimeError(f"Peer 4's download failed: {download_errors[0]}") from download_errors[0]
            actual_hash = hashlib.sha256(download_result[0]).hexdigest()
            verified = actual_hash == target_manifest.file_sha256
            print(f"Downloaded {target_manifest.filename}: {len(download_result[0]):,} bytes")
            print(f"Expected SHA-256: {target_manifest.file_sha256}")
            print(f"Actual SHA-256:   {actual_hash}")
            print(f"SHA-256 verified: {verified}")
            if not verified:
                raise RuntimeError("Downloaded file SHA-256 does not match the manifest")
    finally:
        p2_release.set()
        if download_thread is not None and download_thread.is_alive():
            download_thread.join(timeout=2.0)
        if downloader is not None:
            downloader.close()
        for peer in peers.values():
            peer.heartbeat.stop()
        for peer in peers.values():
            peer.transport.close()


if __name__ == "__main__":
    run_demo()
