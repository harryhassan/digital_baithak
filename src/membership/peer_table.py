"""Thread-safe active peer table and peer metadata model for DBP v1 membership."""

from dataclasses import dataclass, field
import threading
import time
from typing import Any


@dataclass
class PeerInfo:
    """Represents a known remote peer in the Digital Baithak swarm."""

    peer_id: str
    host: str
    port: int
    display_name: str = ""
    last_seen: float = field(default_factory=time.monotonic)
    status: str = "ACTIVE"

    @property
    def address(self) -> tuple[str, int]:
        """Return the UDP (host, port) endpoint tuple for this peer."""
        return (self.host, self.port)

    def to_dict(self) -> dict[str, Any]:
        """Serialize peer identity and endpoint according to DBP v1 PEER_LIST schema."""
        return {
            "peer_id": self.peer_id,
            "display_name": self.display_name or self.peer_id,
            "host": self.host,
            "port": self.port,
        }


class PeerTable:
    """Thread-safe registry tracking active peers and liveness timestamps."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._peers: dict[str, PeerInfo] = {}

    def upsert_peer(
        self,
        peer_id: str,
        host: str,
        port: int,
        display_name: str = "",
        last_seen: float | None = None,
        status: str = "ACTIVE",
    ) -> PeerInfo:
        """Insert or update a peer record and return a copy of the stored PeerInfo."""
        if not peer_id:
            raise ValueError("peer_id must not be empty")
        if not host:
            raise ValueError("host must not be empty")
        if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
            raise ValueError(f"port must be an integer in 1..65535, got {port!r}")

        seen_at = time.monotonic() if last_seen is None else last_seen
        with self._lock:
            existing = self._peers.get(peer_id)
            if existing is None:
                info = PeerInfo(
                    peer_id=peer_id,
                    host=host,
                    port=port,
                    display_name=display_name or peer_id,
                    last_seen=seen_at,
                    status=status,
                )
                self._peers[peer_id] = info
            else:
                existing.host = host
                existing.port = port
                if display_name:
                    existing.display_name = display_name
                existing.last_seen = max(existing.last_seen, seen_at)
                existing.status = status
                info = existing
            return PeerInfo(
                peer_id=info.peer_id,
                host=info.host,
                port=info.port,
                display_name=info.display_name,
                last_seen=info.last_seen,
                status=info.status,
            )

    def remove_peer(self, peer_id: str) -> PeerInfo | None:
        """Remove a peer by ID and return its last PeerInfo, or None if absent."""
        with self._lock:
            return self._peers.pop(peer_id, None)

    def get_peer(self, peer_id: str) -> PeerInfo | None:
        """Return a snapshot copy of one peer record, or None if not present."""
        with self._lock:
            info = self._peers.get(peer_id)
            if info is None:
                return None
            return PeerInfo(
                peer_id=info.peer_id,
                host=info.host,
                port=info.port,
                display_name=info.display_name,
                last_seen=info.last_seen,
                status=info.status,
            )

    def touch_peer(self, peer_id: str, timestamp: float | None = None) -> bool:
        """Refresh last_seen and mark peer ACTIVE if known; returns True if updated."""
        seen_at = time.monotonic() if timestamp is None else timestamp
        with self._lock:
            info = self._peers.get(peer_id)
            if info is None:
                return False
            info.last_seen = max(info.last_seen, seen_at)
            info.status = "ACTIVE"
            return True

    def mark_suspect(self, peer_id: str) -> bool:
        """Mark an existing peer SUSPECT if present; returns True if found."""
        with self._lock:
            info = self._peers.get(peer_id)
            if info is None:
                return False
            info.status = "SUSPECT"
            return True

    def get_active_peers(
        self,
        exclude_peer_id: str | None = None,
        include_suspect: bool = False,
    ) -> list[PeerInfo]:
        """Return snapshot copies of all active (and optionally suspect) peers."""
        allowed_statuses = {"ACTIVE", "SUSPECT"} if include_suspect else {"ACTIVE"}
        with self._lock:
            return [
                PeerInfo(
                    peer_id=info.peer_id,
                    host=info.host,
                    port=info.port,
                    display_name=info.display_name,
                    last_seen=info.last_seen,
                    status=info.status,
                )
                for info in self._peers.values()
                if info.status in allowed_statuses and info.peer_id != exclude_peer_id
            ]

    def get_all_peers(self) -> list[PeerInfo]:
        """Return snapshot copies of every peer currently tracked in the table."""
        with self._lock:
            return [
                PeerInfo(
                    peer_id=info.peer_id,
                    host=info.host,
                    port=info.port,
                    display_name=info.display_name,
                    last_seen=info.last_seen,
                    status=info.status,
                )
                for info in self._peers.values()
            ]

    def to_dict_list(self, exclude_peer_id: str | None = None) -> list[dict[str, Any]]:
        """Serialize active peers into a list of DBP v1 PEER_LIST dictionaries."""
        return [
            peer.to_dict()
            for peer in self.get_active_peers(exclude_peer_id=exclude_peer_id, include_suspect=True)
        ]

    def __len__(self) -> int:
        with self._lock:
            return len(self._peers)

    def __contains__(self, peer_id: object) -> bool:
        if not isinstance(peer_id, str):
            return False
        with self._lock:
            return peer_id in self._peers
