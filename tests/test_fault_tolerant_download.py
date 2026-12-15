"""Tests for the DBP v1 parallel multi-source downloader."""

from dataclasses import dataclass
import hashlib
import math
import os
import struct
import tempfile
import threading
import time
from typing import Sequence

import pytest

from src.protocol.constants import (
    CHUNK_SIZE,
    HEADER_SIZE,
    MAX_UDP_DATAGRAM_SIZE,
    MAX_UDP_PAYLOAD,
    MsgType,
)
from src.protocol.packet import Packet
from src.membership.peer_table import PeerTable
from src.membership.discovery import PeerDiscovery
from src.membership.heartbeat import HeartbeatMonitor
from src.protocol.reliable_udp import ReliableUDPSocket
from src.storage.chunker import FileChunker
from src.storage.manifest import FileManifest, ManifestRegistry
from src.storage.replica_manager import ReplicaManager
from src.transfer.downloader import (
    DownloadError,
    MultiSourceDownloader,
)
from src.transfer.fault_handler import DownloadFaultHandler

_FRAGMENT_HEADER = struct.Struct("!32sI32sI16sHHII")
_FRAGMENT_DATA_MAX = min(MAX_UDP_PAYLOAD, MAX_UDP_DATAGRAM_SIZE) - HEADER_SIZE - _FRAGMENT_HEADER.size


@dataclass(frozen=True)
class Source:
    peer_id: str
    address: tuple[str, int]


@dataclass(frozen=True)
class Manifest:
    file_id: str
    size: int
    chunk_size: int
    chunk_hashes: tuple[str, ...]
    file_sha256: str


class FakeRegistry:
    def __init__(self, manifest: Manifest, holders: Sequence[Source]) -> None:
        self.manifest = manifest
        self.holders = tuple(holders)
        self.queries: list[tuple[str, int]] = []

    def get_manifest(self, file_id: str) -> Manifest | None:
        return self.manifest if file_id.lower() == self.manifest.file_id else None

    def get_chunk_holders(self, file_id: str, chunk_index: int) -> Sequence[Source]:
        self.queries.append((file_id, chunk_index))
        return self.holders


class FakeChunker:
    def __init__(self) -> None:
        self.received: tuple[bytes, ...] | None = None

    def reassemble_file(self, chunks: Sequence[bytes]) -> bytes:
        self.received = tuple(chunks)
        return b"".join(chunks)


class FakeTransport:
    """In-memory transport that emits fragmented CHUNK_DATA responses."""

    sender_id = "down0001"

    def __init__(
        self,
        source_by_address: dict[tuple[str, int], Source],
        chunks: Sequence[bytes],
        corrupt_first_response_from: str | None = None,
    ) -> None:
        self.source_by_address = source_by_address
        self.chunks = tuple(chunks)
        self.corrupt_first_response_from = corrupt_first_response_from
        self.handlers = {}
        self.requests: list[tuple[str, int]] = []
        self.datagram_sizes: list[int] = []
        self._next_seq = 0
        self._lock = threading.Lock()
        self._initial_chunks: set[int] = set()
        self._corrupted: set[tuple[str, int]] = set()
        self._first_chunk_barrier = threading.Barrier(2)

    def register_handler(self, msg_type: MsgType | None, handler) -> None:
        assert msg_type == MsgType.CHUNK_DATA
        self.handlers[msg_type] = handler

    def send_reliable(
        self,
        packet: Packet,
        addr: tuple[str, int],
        wait: bool = False,
        timeout: float | None = None,
        on_failure=None,
    ) -> int:
        assert packet.msg_type == MsgType.CHUNK_REQUEST
        request = packet.json_payload()
        source = self.source_by_address[addr]
        chunk_index = request["chunk_index"]
        with self._lock:
            self.requests.append((source.peer_id, chunk_index))
            is_first_request_for_chunk = chunk_index not in self._initial_chunks
            self._initial_chunks.add(chunk_index)
            synchronize_first_pair = is_first_request_for_chunk and len(self._initial_chunks) <= 2
        if synchronize_first_pair:
            self._first_chunk_barrier.wait(timeout=2.0)
        data = self.chunks[chunk_index]
        with self._lock:
            corrupt = (
                self.corrupt_first_response_from == source.peer_id
                and (source.peer_id, chunk_index) not in self._corrupted
            )
            if corrupt:
                self._corrupted.add((source.peer_id, chunk_index))
        if corrupt:
            data = bytes([data[0] ^ 1]) + data[1:]

        transfer_id = bytes.fromhex(request["transfer_id"])
        digest = bytes.fromhex(request["chunk_sha256"])
        file_digest = bytes.fromhex(request["file_id"])
        fragment_count = math.ceil(len(data) / _FRAGMENT_DATA_MAX)
        for fragment_index in range(fragment_count):
            offset = fragment_index * _FRAGMENT_DATA_MAX
            fragment = data[offset : offset + _FRAGMENT_DATA_MAX]
            envelope = _FRAGMENT_HEADER.pack(
                file_digest,
                chunk_index,
                digest,
                len(self.chunks[chunk_index]),
                transfer_id,
                fragment_index,
                fragment_count,
                offset,
                len(fragment),
            )
            with self._lock:
                seq_num = self._next_seq
                self._next_seq += 1
            response = Packet(
                msg_type=MsgType.CHUNK_DATA,
                seq_num=seq_num,
                sender_id=source.peer_id,
                payload=envelope + fragment,
            )
            self.datagram_sizes.append(HEADER_SIZE + len(response.payload))
            self.handlers[MsgType.CHUNK_DATA](response, addr)

        return packet.seq_num

    def wait_for_ack(self, seq_num: int, timeout: float | None = None) -> bool:
        return True


def make_manifest(chunks: Sequence[bytes]) -> Manifest:
    file_bytes = b"".join(chunks)
    file_hash = hashlib.sha256(file_bytes).hexdigest()
    return Manifest(
        file_id=file_hash,
        size=len(file_bytes),
        chunk_size=CHUNK_SIZE,
        chunk_hashes=tuple(hashlib.sha256(chunk).hexdigest() for chunk in chunks),
        file_sha256=file_hash,
    )


def make_downloader(
    chunks: Sequence[bytes],
    *,
    corrupt_first_response_from: str | None = None,
) -> tuple[MultiSourceDownloader, FakeRegistry, FakeTransport, FakeChunker, tuple[Source, Source]]:
    sources = (
        Source("peer0001", ("127.0.0.1", 9101)),
        Source("peer0002", ("127.0.0.1", 9102)),
    )
    manifest = make_manifest(chunks)
    registry = FakeRegistry(manifest, sources)
    transport = FakeTransport(
        {source.address: source for source in sources},
        chunks,
        corrupt_first_response_from=corrupt_first_response_from,
    )
    chunker = FakeChunker()
    downloader = MultiSourceDownloader(transport, registry, chunker)
    return downloader, registry, transport, chunker, sources


def test_downloads_fragmented_chunks_in_parallel_from_two_sources() -> None:
    chunks = (b"a" * CHUNK_SIZE, b"b" * 777)
    downloader, registry, transport, chunker, sources = make_downloader(chunks)

    result = downloader.download(registry.manifest.file_id)

    assert result == b"".join(chunks)
    assert chunker.received == chunks
    assert registry.queries == [(registry.manifest.file_id, 0), (registry.manifest.file_id, 1)]
    assert {peer_id for peer_id, _ in transport.requests} == {
        source.peer_id for source in sources
    }
    assert all(size <= MAX_UDP_DATAGRAM_SIZE for size in transport.datagram_sizes)
    assert sorted(transport.datagram_sizes, reverse=True)[0] == MAX_UDP_DATAGRAM_SIZE
    assert len(transport.datagram_sizes) == 62  # 61 fragments + 1 small chunk


def test_retries_hash_mismatched_chunk_from_another_replica() -> None:
    chunks = (b"x" * CHUNK_SIZE, b"y" * CHUNK_SIZE)
    downloader, registry, transport, _chunker, _sources = make_downloader(
        chunks,
        corrupt_first_response_from="peer0001",
    )

    assert downloader.download(registry.manifest.file_id) == b"".join(chunks)
    assert ("peer0001", 0) in transport.requests
    assert ("peer0002", 0) in transport.requests


def test_multichunk_download_rejects_a_single_replica_peer() -> None:
    chunks = (b"a" * CHUNK_SIZE, b"b" * CHUNK_SIZE)
    downloader, registry, _transport, _chunker, _sources = make_downloader(chunks)
    registry.holders = registry.holders[:1]

    with pytest.raises(DownloadError, match="at least two distinct peers"):
        downloader.download(registry.manifest.file_id)


class FakeHeartbeatMonitor:
    def __init__(self) -> None:
        self.callback = None

    def subscribe_on_peer_left(self, callback) -> None:
        self.callback = callback

    def peer_left(self, peer_id: str) -> None:
        assert self.callback is not None
        self.callback(peer_id)


def test_peer_left_blacklists_only_active_download_and_requeues_incomplete_chunks() -> None:
    chunks = (b"a" * CHUNK_SIZE, b"b" * CHUNK_SIZE)
    _downloader, registry, _transport, _chunker, sources = make_downloader(chunks)
    monitor = FakeHeartbeatMonitor()
    handler = DownloadFaultHandler(registry, monitor)
    download_id = handler.begin_download(
        registry.manifest.file_id,
        {0: sources, 1: sources},
    )
    handler.next_source(download_id, 0)
    handler.next_source(download_id, 1)
    handler.mark_complete(download_id, 1)

    monitor.peer_left("PEER0001")

    assert handler.is_blacklisted(download_id, "peer0001")
    assert handler.pending_chunks(download_id, "peer0001") == (0,)
    assert handler.next_source(download_id, 0) == sources[1]
    handler.finish_download(download_id)


def test_request_timeout_fails_over_to_another_replica() -> None:
    chunks = (b"a" * CHUNK_SIZE, b"b" * CHUNK_SIZE)
    sources = (
        Source("peer0001", ("127.0.0.1", 9101)),
        Source("peer0002", ("127.0.0.1", 9102)),
    )
    manifest = make_manifest(chunks)
    registry = FakeRegistry(manifest, sources)

    class DropFirstPeerTransport(FakeTransport):
        def send_reliable(self, packet, addr, wait=False, timeout=None, on_failure=None):
            source = self.source_by_address[addr]
            if source.peer_id == "peer0001":
                request = packet.json_payload()
                with self._lock:
                    self.requests.append((source.peer_id, request["chunk_index"]))
                return packet.seq_num
            return super().send_reliable(packet, addr, wait, timeout, on_failure)

    transport = DropFirstPeerTransport(
        {source.address: source for source in sources}, chunks
    )
    handler = DownloadFaultHandler(registry, request_timeout=0.02)
    downloader = MultiSourceDownloader(
        transport,
        registry,
        FakeChunker(),
        fault_handler=handler,
    )

    assert downloader.download(manifest.file_id) == b"".join(chunks)
    assert handler.request_timeout == 0.02
    assert ("peer0001", 0) in transport.requests
    assert ("peer0002", 0) in transport.requests


class RecordingChunkStoreTransport:
    sender_id = "peer0001"

    def __init__(self, *, acknowledge: bool = True) -> None:
        self.acknowledge = acknowledge
        self.sent: list[tuple[Packet, tuple[str, int]]] = []

    def send_reliable(self, packet: Packet, addr: tuple[str, int]) -> int:
        self.sent.append((packet, addr))
        return packet.seq_num

    def wait_for_ack(self, seq_num: int, timeout: float | None = None) -> bool:
        return self.acknowledge


def _rereplication_fixture(*, acknowledge: bool = True):
    chunk = b"z" * CHUNK_SIZE
    digest = hashlib.sha256(chunk).hexdigest()
    manifest = FileManifest(
        file_id=digest,
        filename="payload.bin",
        file_size=len(chunk),
        file_sha256=digest,
        total_chunks=1,
        chunk_hashes=[digest],
        chunk_locations={0: {"peer0001", "peer0002"}},
    )
    registry = ManifestRegistry()
    registry.register_manifest(manifest)
    peers = PeerTable()
    peers.upsert_peer("peer0002", "127.0.0.1", 9202)
    peers.upsert_peer("peer0003", "127.0.0.1", 9203)
    transport = RecordingChunkStoreTransport(acknowledge=acknowledge)
    handler = DownloadFaultHandler(
        registry,
        local_peer_id="peer0001",
        peer_table=peers,
        chunk_store={(digest, 0): chunk},
        transport=transport,
    )
    return handler, registry, transport, digest


def test_peer_departure_rereplicates_local_chunk_with_dbp_fragment_envelope() -> None:
    handler, registry, transport, file_id = _rereplication_fixture()

    handler.on_peer_left("peer0002")

    assert registry.get_chunk_holders(file_id, 0) == ("peer0001", "peer0003")
    assert handler.rereplicated_chunks == [(file_id, 0, "peer0003")]
    assert handler.rereplication_errors == []
    assert len(transport.sent) == (CHUNK_SIZE + _FRAGMENT_DATA_MAX - 1) // _FRAGMENT_DATA_MAX
    transfer_ids = set()
    reassembled = bytearray()
    for packet, address in transport.sent:
        assert packet.msg_type == MsgType.CHUNK_STORE
        assert address == ("127.0.0.1", 9203)
        assert len(packet.pack()) <= MAX_UDP_DATAGRAM_SIZE
        envelope = _FRAGMENT_HEADER.unpack(packet.payload[: _FRAGMENT_HEADER.size])
        assert envelope[0].hex() == file_id
        assert envelope[1] == 0
        assert envelope[2].hex() == file_id
        assert envelope[3] == CHUNK_SIZE
        transfer_ids.add(envelope[4])
        assert envelope[6] == (CHUNK_SIZE + _FRAGMENT_DATA_MAX - 1) // _FRAGMENT_DATA_MAX
        assert envelope[7] == len(reassembled)
        fragment = packet.payload[_FRAGMENT_HEADER.size :]
        assert envelope[8] == len(fragment)
        reassembled.extend(fragment)
    assert len(transfer_ids) == 1
    assert reassembled == b"z" * CHUNK_SIZE


def test_rereplication_does_not_advertise_unacknowledged_chunk() -> None:
    handler, registry, transport, file_id = _rereplication_fixture(acknowledge=False)

    handler.on_peer_left("peer0002")

    assert registry.get_chunk_holders(file_id, 0) == ("peer0001",)
    assert handler.rereplicated_chunks == []
    assert len(transport.sent) == 1
    assert handler.rereplication_errors


class _RealFileChunkerAdapter:
    """Adapt the storage file reassembler to the downloader's byte interface."""

    def __init__(self, manifest: FileManifest) -> None:
        self.manifest = manifest

    def reassemble_file(self, chunks: Sequence[bytes]) -> bytes:
        with tempfile.TemporaryDirectory() as directory:
            output = os.path.join(directory, "download.bin")
            indexed = dict(enumerate(chunks))
            assert FileChunker.reassemble_file(
                indexed,
                self.manifest.total_chunks,
                self.manifest.file_sha256,
                output,
            )
            with open(output, "rb") as downloaded:
                return downloaded.read()


def test_four_real_udp_peers_fail_over_after_peer_crashes_mid_chunk() -> None:
    """A partial CHUNK_DATA transfer from a crashed replica recovers via another."""
    peer_ids = ("PEER0001", "PEER0002", "PEER0003", "PEER0004")
    sockets = {
        peer_id: ReliableUDPSocket(
            host="127.0.0.1", port=0, sender_id=peer_id, ack_timeout=0.10,
            max_retries=8,
        )
        for peer_id in peer_ids
    }
    tables = {peer_id: PeerTable() for peer_id in peer_ids}
    discoveries: dict[str, PeerDiscovery] = {}
    monitors: dict[str, HeartbeatMonitor] = {}
    managers: dict[str, ReplicaManager] = {}
    registry = ManifestRegistry()
    source_requests: list[tuple[str, int]] = []
    request_lock = threading.Lock()
    crash_started = threading.Event()
    crash_closed = threading.Event()
    departures: list[str] = []
    downloader: MultiSourceDownloader | None = None
    try:
        for peer_id, sock in sockets.items():
            discoveries[peer_id] = PeerDiscovery(
                sock, tables[peer_id], display_name=peer_id,
                advertise_host="127.0.0.1", port_range=(),
            )
            for known_id, known_socket in sockets.items():
                if known_id != peer_id:
                    tables[peer_id].upsert_peer(
                        known_id, "127.0.0.1", known_socket.port,
                    )
                managers[peer_id] = ReplicaManager(sock, tables[peer_id], registry)

        source_path = os.path.join(tempfile.gettempdir(), "db16-integration-source.bin")
        original = bytes((index * 31 + 17) % 256 for index in range(2_500_000))
        with open(source_path, "wb") as source_file:
            source_file.write(original)
        try:
            file_hash, chunk_data = FileChunker.split_file(source_path)
        finally:
            os.unlink(source_path)
        manifest = FileManifest(
            file_id=file_hash,
            filename="integration-payload.bin",
            file_size=len(original),
            file_sha256=file_hash,
            total_chunks=len(chunk_data),
            chunk_hashes=[chunk.sha256 for chunk in chunk_data],
        )

        tables["PEER0001"].remove_peer("PEER0004")
        managers["PEER0001"].replicate_file(manifest, chunk_data)
        # Ensure every chunk has a surviving Peer 3 replica after Peer 2 exits.
        # The ordinary R=2 placement remains distributed over Peers 1–3; this
        # adds only missing Peer 3 copies through ReplicaManager's real wire path.
        for chunk in chunk_data:
            holders = registry.get_chunk_holders(file_hash, chunk.index)
            if "PEER0003" not in holders:
                peer3 = tables["PEER0001"].get_peer("PEER0003")
                assert peer3 is not None
                managers["PEER0001"]._send_chunk(
                    manifest, chunk.index, chunk.data, "PEER0003", peer3.address,
                )
                registry.add_chunk_holder(file_hash, chunk.index, "PEER0003")
        assert all(
            "PEER0004" not in registry.get_chunk_holders(file_hash, index)
            for index in range(manifest.total_chunks)
        )

        class _Peer4Registry:
            def get_manifest(self, requested_file_id: str):
                return registry.get_manifest(requested_file_id)

            def get_chunk_holders(self, requested_file_id: str, chunk_index: int):
                return tuple(
                    peer
                    for peer_id in registry.get_chunk_holders(requested_file_id, chunk_index)
                    if (peer := tables["PEER0004"].get_peer(peer_id)) is not None
                )

        peer4_registry = _Peer4Registry()
        monitors["PEER0004"] = HeartbeatMonitor(
            sockets["PEER0004"], tables["PEER0004"], heartbeat_interval=0.05,
            peer_timeout=0.02, sweep_interval=0.01, auto_start=False,
            on_peer_left=departures.append,
        )
        fault_handler = DownloadFaultHandler(
            peer4_registry, monitors["PEER0004"], request_timeout=0.8,
        )

        fragment_header = struct.Struct("!32sI32sI16sHHII")
        max_data = min(MAX_UDP_PAYLOAD, MAX_UDP_DATAGRAM_SIZE) - HEADER_SIZE - fragment_header.size

        def serve_chunk(peer_id: str, packet: Packet, address: tuple[str, int]) -> None:
            if packet.msg_type != MsgType.CHUNK_REQUEST:
                return
            request = packet.json_payload()
            file_id = request["file_id"]
            chunk_index = int(request["chunk_index"])
            with request_lock:
                source_requests.append((peer_id, chunk_index))
            chunk = managers[peer_id].get_chunk(file_id, chunk_index)
            if chunk is None:
                return
            transfer_id = bytes.fromhex(request["transfer_id"])
            digest = bytes.fromhex(request["chunk_sha256"])
            fragment_count = math.ceil(len(chunk) / max_data)
            for fragment_index in range(fragment_count):
                offset = fragment_index * max_data
                fragment = chunk[offset : offset + max_data]
                envelope = fragment_header.pack(
                    bytes.fromhex(file_id), chunk_index, digest, len(chunk),
                    transfer_id, fragment_index, fragment_count, offset,
                    len(fragment),
                )
                response = Packet(
                    msg_type=MsgType.CHUNK_DATA, seq_num=0,
                    sender_id=peer_id, payload=envelope + fragment,
                )
                if peer_id == "PEER0002":
                    sockets[peer_id].send_unreliable(response, address)
                    crash_started.set()
                    sockets[peer_id].close()
                    crash_closed.set()
                    time.sleep(0.03)
                    tables["PEER0004"].touch_peer("PEER0001")
                    tables["PEER0004"].touch_peer("PEER0003")
                    monitors["PEER0004"].sweep_once()
                    return
                sockets[peer_id].send_reliable(response, address)

        for peer_id in ("PEER0001", "PEER0002", "PEER0003"):
            sockets[peer_id].register_handler(
                MsgType.CHUNK_REQUEST,
                lambda packet, address, source_id=peer_id: serve_chunk(
                    source_id, packet, address
                ),
            )

        downloader = MultiSourceDownloader(
            sockets["PEER0004"], peer4_registry, _RealFileChunkerAdapter(manifest),
            request_timeout=0.8, response_timeout=0.8,
            fault_handler=fault_handler,
        )
        result_box: list[bytes] = []
        error_box: list[BaseException] = []

        def run_download() -> None:
            try:
                result_box.append(downloader.download(file_hash))
            except BaseException as exc:
                error_box.append(exc)

        download_thread = threading.Thread(target=run_download, daemon=True)
        download_thread.start()
        assert crash_started.wait(timeout=8), (
            f"Peer 2 was never selected; requests={source_requests!r}, "
            f"errors={error_box!r}, holders={registry.get_chunk_holders(file_hash, 0)!r}"
        )
        assert crash_closed.wait(timeout=2), "Peer 2 did not close mid-transfer"
        download_thread.join(timeout=20)
        assert not download_thread.is_alive(), "download did not finish after peer failover"
        assert not error_box, f"download failed after failover: {error_box!r}"
        assert result_box == [original]
        assert hashlib.sha256(result_box[0]).hexdigest() == manifest.file_sha256
        assert any(peer_id == "PEER0002" for peer_id, _ in source_requests)
        assert any(peer_id == "PEER0003" for peer_id, _ in source_requests)
        assert "PEER0002" in departures
    finally:
        if downloader is not None:
            downloader.close()
        for monitor in monitors.values():
            monitor.stop()
        for sock in sockets.values():
            sock.close()
