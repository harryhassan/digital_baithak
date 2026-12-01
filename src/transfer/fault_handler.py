"""Mid-download replica failover driven by peer departure and request timeouts.

The membership package is still evolving, so this module uses structural
interfaces rather than importing a concrete HeartbeatMonitor or storage
registry implementation.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import threading
from typing import Callable, Protocol, Sequence
import uuid


class ReplicaPeer(Protocol):
    """Replica identity required by download failover."""

    peer_id: str


class ReplicaRegistry(Protocol):
    """Registry query used to find alternate chunk sources."""

    def get_chunk_holders(self, file_id: str, chunk_index: int) -> Sequence[ReplicaPeer]:
        """Return currently known peers that hold a chunk."""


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
    ) -> None:
        if request_timeout <= 0:
            raise ValueError("request_timeout must be positive")
        self._registry = manifest_registry
        self.request_timeout = request_timeout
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

    def _require_download(self, download_id: str) -> _DownloadState:
        try:
            return self._downloads[download_id]
        except KeyError as exc:
            raise KeyError(f"Unknown or finished download {download_id}") from exc

    @staticmethod
    def _peer_key(peer_id: str) -> str:
        return peer_id.rstrip("\x00").upper()
