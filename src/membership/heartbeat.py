"""Heartbeat liveness monitor and crash/leave detection for DBP v1 membership."""

import threading
import time
from typing import Callable

from src.membership.peer_table import PeerTable
from src.protocol.constants import HEARTBEAT_INTERVAL, PEER_TIMEOUT, MsgType
from src.protocol.packet import Packet
from src.protocol.reliable_udp import Address, ReliableUDPSocket

PeerLeftCallback = Callable[[str], None]


class HeartbeatMonitor:
    """Periodically sends HEARTBEAT probes and detects peer departures or crashes."""

    def __init__(
        self,
        transport: ReliableUDPSocket,
        peer_table: PeerTable,
        heartbeat_interval: float = HEARTBEAT_INTERVAL,
        peer_timeout: float = PEER_TIMEOUT,
        sweep_interval: float = 1.0,
        on_peer_left: PeerLeftCallback | None = None,
        auto_start: bool = True,
    ) -> None:
        if heartbeat_interval <= 0 or peer_timeout <= 0 or sweep_interval <= 0:
            raise ValueError("heartbeat_interval, peer_timeout, and sweep_interval must be positive")

        self.transport = transport
        self.peer_table = peer_table
        self.peer_id: str = transport.sender_id
        self.heartbeat_interval = heartbeat_interval
        self.peer_timeout = peer_timeout
        self.sweep_interval = sweep_interval

        self._lock = threading.RLock()
        self._callbacks: list[PeerLeftCallback] = []
        if on_peer_left is not None:
            self._callbacks.append(on_peer_left)

        self._stop_event = threading.Event()
        self._closed = False
        self._hb_thread: threading.Thread | None = None
        self._sweep_thread: threading.Thread | None = None

        self.transport.register_handler(MsgType.HEARTBEAT, self._handle_heartbeat)
        self.transport.register_handler(MsgType.LEAVE, self._handle_leave)

        if auto_start:
            self.start()

    def subscribe_on_peer_left(self, callback: PeerLeftCallback) -> None:
        """Register a callback invoked with dead_peer_id when a peer leaves or times out."""
        with self._lock:
            if callback not in self._callbacks:
                self._callbacks.append(callback)

    def subscribe_departures(self, callback: PeerLeftCallback) -> None:
        """Alias for :meth:`subscribe_on_peer_left`."""
        self.subscribe_on_peer_left(callback)

    def start(self) -> None:
        """Start background heartbeat sender and timeout sweeper daemon threads."""
        with self._lock:
            if self._closed:
                raise RuntimeError("Cannot start a stopped HeartbeatMonitor")
            if self._hb_thread is not None and self._hb_thread.is_alive():
                return
            self._stop_event.clear()
            self._hb_thread = threading.Thread(
                target=self._heartbeat_loop,
                name=f"dbp-hb-{self.transport.port}",
                daemon=True,
            )
            self._sweep_thread = threading.Thread(
                target=self._sweep_loop,
                name=f"dbp-sweep-{self.transport.port}",
                daemon=True,
            )
            self._hb_thread.start()
            self._sweep_thread.start()

    def stop(self) -> None:
        """Stop background heartbeat and sweep threads cleanly."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._stop_event.set()
            hb_t = self._hb_thread
            sw_t = self._sweep_thread
            self._hb_thread = None
            self._sweep_thread = None

        current = threading.current_thread()
        if hb_t is not None and hb_t is not current:
            hb_t.join(timeout=1.0)
        if sw_t is not None and sw_t is not current:
            sw_t.join(timeout=1.0)

    def close(self) -> None:
        """Alias for :meth:`stop`."""
        self.stop()

    def __enter__(self) -> "HeartbeatMonitor":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.stop()

    def send_heartbeats_once(self) -> None:
        """Send one HEARTBEAT (0x03) packet to every currently active peer."""
        peers = self.peer_table.get_active_peers(
            exclude_peer_id=self.peer_id,
            include_suspect=True,
        )
        for peer in peers:
            pkt = Packet(
                msg_type=MsgType.HEARTBEAT,
                seq_num=0,
                sender_id=self.peer_id,
                payload=b"",
            )
            try:
                self.transport.send_unreliable(pkt, peer.address)
            except OSError:
                continue

    def send_leave(self, reason: str = "shutdown", wait: bool = False) -> None:
        """Broadcast a graceful LEAVE (0x04) notification to all active peers."""
        peers = self.peer_table.get_active_peers(
            exclude_peer_id=self.peer_id,
            include_suspect=True,
        )
        seqs: list[int] = []
        for peer in peers:
            pkt = Packet.from_json(
                MsgType.LEAVE,
                0,
                self.peer_id,
                {"reason": reason or "shutdown"},
            )
            try:
                seq = self.transport.send_reliable(pkt, peer.address)
                seqs.append(seq)
            except (OSError, RuntimeError):
                continue
        if wait:
            for seq in seqs:
                self.transport.wait_for_ack(seq, timeout=0.5)

    def sweep_once(self) -> list[str]:
        """Expire peers silent beyond peer_timeout and notify departure callbacks."""
        now = time.monotonic()
        expired_ids: list[str] = []
        for peer in self.peer_table.get_all_peers():
            if peer.peer_id == self.peer_id:
                continue
            if now - peer.last_seen > self.peer_timeout:
                removed = self.peer_table.remove_peer(peer.peer_id)
                if removed is not None:
                    expired_ids.append(removed.peer_id)

        for dead_peer_id in expired_ids:
            self._notify_peer_left(dead_peer_id)
        return expired_ids

    def _notify_peer_left(self, peer_id: str) -> None:
        with self._lock:
            callbacks = list(self._callbacks)
        for callback in callbacks:
            try:
                callback(peer_id)
            except Exception:
                pass

    def _handle_heartbeat(self, packet: Packet, _addr: Address) -> None:
        if packet.sender_id and packet.sender_id != self.peer_id:
            self.peer_table.touch_peer(packet.sender_id)

    def _handle_leave(self, packet: Packet, _addr: Address) -> None:
        peer_id = packet.sender_id
        if not peer_id or peer_id == self.peer_id:
            return
        removed = self.peer_table.remove_peer(peer_id)
        if removed is not None:
            threading.Thread(
                target=self._notify_peer_left,
                args=(removed.peer_id,),
                name=f"dbp-leave-{removed.peer_id}",
                daemon=True,
            ).start()

    def _heartbeat_loop(self) -> None:
        while not self._stop_event.wait(self.heartbeat_interval):
            self.send_heartbeats_once()

    def _sweep_loop(self) -> None:
        while not self._stop_event.wait(self.sweep_interval):
            self.sweep_once()
