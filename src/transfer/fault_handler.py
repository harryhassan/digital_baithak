"""Mid-download replica failover driven by peer departure and request timeouts.

The membership package is still evolving, so this module uses structural
interfaces rather than importing a concrete HeartbeatMonitor or storage
registry implementation.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import struct
import threading
from typing import Callable, MutableMapping, Protocol, Sequence
import uuid

from src.protocol.constants import (
    CHUNK_SIZE,
    HEADER_SIZE,
    MAX_UDP_DATAGRAM_SIZE,
    MAX_UDP_PAYLOAD,
    REPLICATION_FACTOR,
    MsgType,
)
from src.protocol.packet import Packet

Address = tuple[str, int]
_CHUNK_FRAGMENT = struct.Struct("!32sI32sI16sHHII")
_CHUNK_FRAGMENT_SIZE = _CHUNK_FRAGMENT.size
_MAX_FRAGMENT_DATA = min(MAX_UDP_PAYLOAD, MAX_UDP_DATAGRAM_SIZE) - HEADER_SIZE - _CHUNK_FRAGMENT_SIZE


class ReplicaPeer(Protocol):
    """Replica identity required by download failover."""

    peer_id: str


class ActiveReplicaPeer(ReplicaPeer, Protocol):
    """Active peer endpoint used as a re-replication destination."""

    address: Address


class ReplicaRegistry(Protocol):
    """Registry query used to find alternate chunk sources."""

    def get_chunk_holders(self, file_id: str, chunk_index: int) -> Sequence[str]:
        """Return currently known peers that hold a chunk."""

    def get_under_replicated_chunks(
        self, min_replicas: int = REPLICATION_FACTOR
    ) -> list[tuple[str, int, set[str]]]: ...

    def get_manifest(self, file_id: str) -> FileManifestSnapshot | None: ...

    def add_chunk_holder(self, file_id: str, chunk_index: int, peer_id: str) -> None: ...

    def remove_peer_from_all(self, peer_id: str) -> None: ...


class FileManifestSnapshot(Protocol):
    """Manifest metadata required to validate and replicate a local chunk."""

    file_size: int
    chunk_hashes: Sequence[str]


class ActivePeerTable(Protocol):
    """Membership view used to select another active replica."""

    def get_active_peers(
        self, exclude_peer_id: str | None = None, include_suspect: bool = False
    ) -> Sequence[ActiveReplicaPeer]: ...


class ChunkStoreTransport(Protocol):
    """Reliable transport interface for DBP CHUNK_STORE packets."""

    sender_id: str

    def send_reliable(self, packet: Packet, addr: Address) -> int: ...

    def wait_for_ack(self, seq_num: int, timeout: float | None = None) -> bool: ...


PeerLeftCallback = Callable[[str], None]


class HeartbeatMonitor(Protocol):
    """Heartbeat monitor callback contract expected by this module."""

    def subscribe_on_peer_left(self, callback: PeerLeftCallback) -> None:
        """Subscribe to ``on_peer_left(dead_peer_id)`` notifications."""


@dataclass
class _ChunkState:
    candidates: tuple[ReplicaPeer, ...]
    attempted: set[str] = field(default_factory=set)
    assigned_peer: str | None = None
    complete: bool = False


@dataclass
class _DownloadState:
    file_id: str
    blacklisted: set[str] = field(default_factory=set)
    chunks: dict[int, _ChunkState] = field(default_factory=dict)
    wake_callbacks: dict[str, list[Callable[[], None]]] = field(default_factory=dict)
    requeued_chunks: set[int] = field(default_factory=set)


class DownloadFaultHandler:
    """Track active source assignments and requeue chunks after peer failure.

    A peer is blacklisted only for the active download. The default request
    timeout is 1.5 seconds. A monitor can be supplied now or attached later
    using :meth:`subscribe`; its callback must provide the departed peer ID.
    """

    REQUEST_TIMEOUT_SECONDS = 1.5

    def __init__(
        self,
        manifest_registry: ReplicaRegistry,
        heartbeat_monitor: HeartbeatMonitor | None = None,
        *,
        request_timeout: float = REQUEST_TIMEOUT_SECONDS,
        local_peer_id: str | None = None,
        peer_table: ActivePeerTable | None = None,
        chunk_store: MutableMapping[tuple[str, int], bytes] | None = None,
        transport: ChunkStoreTransport | None = None,
        replication_factor: int = REPLICATION_FACTOR,
        ack_timeout: float = 0.25,
    ) -> None:
        if request_timeout <= 0:
            raise ValueError("request_timeout must be positive")
        self._registry = manifest_registry
        self.request_timeout = request_timeout
        self._local_peer_id = local_peer_id or (
            transport.sender_id if transport is not None else None
        )
        self._peer_table = peer_table
        self._chunk_store = chunk_store
        self._transport = transport
        if replication_factor < REPLICATION_FACTOR:
            raise ValueError(f"replication_factor must be at least {REPLICATION_FACTOR}")
        if ack_timeout <= 0:
            raise ValueError("ack_timeout must be positive")
        self._replication_factor = replication_factor
        self._ack_timeout = ack_timeout
        self.rereplication_errors: list[str] = []
        self.rereplicated_chunks: list[tuple[str, int, str]] = []
        self._lock = threading.RLock()
        self._downloads: dict[str, _DownloadState] = {}
        if heartbeat_monitor is not None:
            self.subscribe(heartbeat_monitor)

    def subscribe(self, heartbeat_monitor: HeartbeatMonitor) -> None:
        """Subscribe this handler to the monitor's peer-left callback."""
        heartbeat_monitor.subscribe_on_peer_left(self.on_peer_left)

    def begin_download(
        self,
        file_id: str,
        holders_by_chunk: dict[int, Sequence[ReplicaPeer]],
    ) -> str:
        """Create per-download state using current replica locations."""
        download_id = uuid.uuid4().hex
        chunks = {
            index: _ChunkState(tuple(peers))
            for index, peers in holders_by_chunk.items()
        }
        with self._lock:
            self._downloads[download_id] = _DownloadState(file_id, chunks=chunks)
        return download_id

    def finish_download(self, download_id: str) -> None:
        """Discard temporary blacklist and assignment state after completion."""
        with self._lock:
            self._downloads.pop(download_id, None)

    def is_blacklisted(self, download_id: str, peer_id: str) -> bool:
        """Return whether a peer has failed in this active download."""
        with self._lock:
            state = self._downloads.get(download_id)
            return state is None or self._peer_key(peer_id) in state.blacklisted

    def next_source(self, download_id: str, chunk_index: int) -> ReplicaPeer | None:
        """Assign a surviving, unattempted replica for a pending chunk."""
        with self._lock:
            state = self._require_download(download_id)
            chunk = state.chunks[chunk_index]
            for peer in chunk.candidates:
                key = self._peer_key(peer.peer_id)
                if key not in state.blacklisted and key not in chunk.attempted:
                    chunk.attempted.add(key)
                    chunk.assigned_peer = key
                    state.requeued_chunks.discard(chunk_index)
                    return peer
            # A peer-left event may have changed the registry since download
            # start. Refresh candidates so newly advertised replicas can join.
            refreshed = self._registry.get_chunk_holders(state.file_id, chunk_index)
            known = {self._peer_key(peer.peer_id) for peer in chunk.candidates}
            chunk.candidates += tuple(
                peer for peer in refreshed if self._peer_key(peer.peer_id) not in known
            )
            for peer in chunk.candidates:
                key = self._peer_key(peer.peer_id)
                if key not in state.blacklisted and key not in chunk.attempted:
                    chunk.attempted.add(key)
                    chunk.assigned_peer = key
                    state.requeued_chunks.discard(chunk_index)
                    return peer
            return None

    def watch_assignment(
        self,
        download_id: str,
        chunk_index: int,
        peer_id: str,
        wake: Callable[[], None],
    ) -> None:
        """Register a wake-up callback for an in-flight chunk request."""
        key = self._peer_key(peer_id)
        with self._lock:
            state = self._require_download(download_id)
            chunk = state.chunks[chunk_index]
            chunk.assigned_peer = key
            if key in state.blacklisted:
                wake()
            else:
                state.wake_callbacks.setdefault(key, []).append(wake)

    def unwatch_assignment(self, download_id: str, peer_id: str, wake: Callable[[], None]) -> None:
        """Remove an in-flight callback once its request attempt ends."""
        key = self._peer_key(peer_id)
        with self._lock:
            state = self._downloads.get(download_id)
            if state is None:
                return
            callbacks = state.wake_callbacks.get(key, [])
            state.wake_callbacks[key] = [callback for callback in callbacks if callback is not wake]
            if not state.wake_callbacks[key]:
                state.wake_callbacks.pop(key, None)

    def mark_complete(self, download_id: str, chunk_index: int) -> None:
        """Preserve verified chunk completion across later peer failures."""
        with self._lock:
            self._require_download(download_id).chunks[chunk_index].complete = True

    def pending_chunks(self, download_id: str, peer_id: str) -> tuple[int, ...]:
        """Return incomplete chunks that were assigned to a departed peer."""
        key = self._peer_key(peer_id)
        with self._lock:
            state = self._require_download(download_id)
            return tuple(sorted(state.requeued_chunks))

    def on_peer_left(self, dead_peer_id: str) -> None:
        """Blacklist a departed peer and wake all requests assigned to it."""
        key = self._peer_key(dead_peer_id)
        wakes: list[Callable[[], None]] = []
        with self._lock:
            for state in self._downloads.values():
                state.blacklisted.add(key)
                wakes.extend(state.wake_callbacks.pop(key, ()))
                for chunk_index, chunk in state.chunks.items():
                    if chunk.assigned_peer == key and not chunk.complete:
                        # Clear the assignment so next_source immediately
                        # selects a surviving replica, while retaining the
                        # attempted set so we never loop back to the dead peer.
                        chunk.assigned_peer = None
                        state.requeued_chunks.add(chunk_index)
        for wake in wakes:
            wake()
        self._rereplicate_after_departure(dead_peer_id)

    def _rereplicate_after_departure(self, dead_peer_id: str) -> None:
        """Replace local replicas lost with a departed peer, when configured."""
        if (
            self._local_peer_id is None
            or self._peer_table is None
            or self._chunk_store is None
            or self._transport is None
        ):
            return

        local_id = self._peer_key(self._local_peer_id)
        dead_id = self._peer_key(dead_peer_id)
        self.rereplication_errors.clear()
        self.rereplicated_chunks.clear()
        try:
            # Keep the registry's replica count consistent with the departure
            # before querying for chunks below the target.
            self._registry.remove_peer_from_all(dead_peer_id)
            if dead_id != dead_peer_id:
                self._registry.remove_peer_from_all(dead_id)
            under_replicated = self._registry.get_under_replicated_chunks(
                min_replicas=self._replication_factor
            )
            active_peers = tuple(
                peer
                for peer in self._peer_table.get_active_peers(exclude_peer_id=self._local_peer_id)
                if self._peer_key(peer.peer_id) != dead_id
            )
        except Exception as exc:
            self.rereplication_errors.append(f"registry or peer lookup failed: {exc}")
            return

        for file_id, chunk_index, listed_holders in under_replicated:
            holders = set(listed_holders)
            if local_id not in {self._peer_key(peer_id) for peer_id in holders}:
                continue
            data = self._chunk_store.get((file_id, chunk_index))
            manifest = self._registry.get_manifest(file_id)
            if data is None or manifest is None:
                continue
            if not 0 <= chunk_index < len(manifest.chunk_hashes):
                self.rereplication_errors.append(
                    f"manifest chunk index {chunk_index} is invalid for {file_id}"
                )
                continue
            expected_holders = {self._peer_key(peer_id) for peer_id in holders}
            expected_holders.discard(dead_id)
            expected_length = min(
                CHUNK_SIZE,
                manifest.file_size - chunk_index * CHUNK_SIZE,
            )
            if (
                not isinstance(data, bytes)
                or len(data) != expected_length
                or hashlib.sha256(data).hexdigest() != manifest.chunk_hashes[chunk_index]
            ):
                self.rereplication_errors.append(
                    f"local chunk {file_id}:{chunk_index} failed manifest validation"
                )
                continue

            candidates = [
                peer
                for peer in active_peers
                if self._peer_key(peer.peer_id) not in expected_holders
            ]
            for peer in candidates:
                if len(expected_holders) >= self._replication_factor:
                    break
                try:
                    self._send_chunk_store(
                        file_id,
                        chunk_index,
                        data,
                        manifest.chunk_hashes[chunk_index],
                        peer,
                    )
                    # Only publish the new holder after every fragment was
                    # reliably acknowledged by the receiver.
                    self._registry.add_chunk_holder(file_id, chunk_index, peer.peer_id)
                    expected_holders.add(self._peer_key(peer.peer_id))
                    self.rereplicated_chunks.append((file_id, chunk_index, peer.peer_id))
                except Exception as exc:
                    self.rereplication_errors.append(
                        f"could not replicate {file_id}:{chunk_index} to {peer.peer_id}: {exc}"
                    )

    def _send_chunk_store(
        self,
        file_id: str,
        chunk_index: int,
        data: bytes,
        digest_hex: str,
        peer: ActiveReplicaPeer,
    ) -> None:
        """Send a verified chunk using the DBP v1 §5 binary fragment envelope."""
        if _MAX_FRAGMENT_DATA <= 0:
            raise RuntimeError("DBP datagram limit cannot hold a chunk fragment")
        fragment_count = (len(data) + _MAX_FRAGMENT_DATA - 1) // _MAX_FRAGMENT_DATA
        if not 1 <= fragment_count <= 0xFFFF:
            raise ValueError("chunk requires an unsupported fragment count")
        file_digest = bytes.fromhex(file_id)
        chunk_digest = bytes.fromhex(digest_hex)
        transfer_id = uuid.uuid4().bytes
        for fragment_index in range(fragment_count):
            offset = fragment_index * _MAX_FRAGMENT_DATA
            fragment = data[offset : offset + _MAX_FRAGMENT_DATA]
            envelope = _CHUNK_FRAGMENT.pack(
                file_digest,
                chunk_index,
                chunk_digest,
                len(data),
                transfer_id,
                fragment_index,
                fragment_count,
                offset,
                len(fragment),
            )
            packet = Packet(
                msg_type=MsgType.CHUNK_STORE,
                seq_num=0,
                sender_id=self._transport.sender_id,
                payload=envelope + fragment,
            )
            if HEADER_SIZE + len(packet.payload) > min(
                MAX_UDP_PAYLOAD, MAX_UDP_DATAGRAM_SIZE
            ):
                raise ValueError("CHUNK_STORE fragment exceeds the configured safe UDP limit")
            seq_num = self._transport.send_reliable(packet, peer.address)
            if not self._transport.wait_for_ack(seq_num, timeout=self._ack_timeout):
                raise TimeoutError(f"no CHUNK_STORE ACK from {peer.peer_id}")

    def _require_download(self, download_id: str) -> _DownloadState:
        try:
            return self._downloads[download_id]
        except KeyError as exc:
            raise KeyError(f"Unknown or finished download {download_id}") from exc

    @staticmethod
    def _peer_key(peer_id: str) -> str:
        return peer_id.rstrip("\x00").upper()
