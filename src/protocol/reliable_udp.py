"""Reliable UDP transport engine (DBP v1 ARQ with ACKs, retransmission, and deduplication)."""

from collections import OrderedDict
from dataclasses import dataclass
import random
import socket
import threading
import time
from typing import Callable
import uuid

from src.protocol.constants import ACK_TIMEOUT, MAX_RETRIES, MAX_UDP_PAYLOAD, MsgType
from src.protocol.packet import Packet

Address = tuple[str, int]
PacketHandler = Callable[[Packet, Address], None]
FailureHandler = Callable[[int, Address], None]


@dataclass
class PendingTransmission:
    """Tracks an unacknowledged reliable packet awaiting an ACK."""

    packet_bytes: bytes
    addr: Address
    sent_time: float
    retries: int = 0
    on_failure: FailureHandler | None = None


class ReliableUDPSocket:
    """Thread-safe UDP socket providing DBP v1 ARQ reliability and deduplication."""

    def __init__(
        self,
        host: str = "0.0.0.0",
        port: int = 0,
        sender_id: str | None = None,
        ack_timeout: float = ACK_TIMEOUT,
        max_retries: int = MAX_RETRIES,
        simulated_loss_rate: float = 0.0,
        max_seen_packets: int = 10000,
        auto_start: bool = True,
    ) -> None:
        if not 0.0 <= simulated_loss_rate <= 1.0:
            raise ValueError("simulated_loss_rate must be between 0.0 and 1.0")

        self.sender_id: str = (sender_id or uuid.uuid4().hex[:8])[:8]
        self.ack_timeout: float = ack_timeout
        self.max_retries: int = max_retries
        self.simulated_loss_rate: float = simulated_loss_rate
        self._max_seen_packets: int = max_seen_packets

        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            for opt in (socket.SO_RCVBUF, socket.SO_SNDBUF):
                try:
                    self._sock.setsockopt(socket.SOL_SOCKET, opt, 262144)
                except OSError:
                    pass
            if hasattr(socket, "SIO_UDP_CONNRESET"):
                try:
                    self._sock.ioctl(socket.SIO_UDP_CONNRESET, False)
                except OSError:
                    pass
            self._sock.bind((host, port))
            self._sock.settimeout(0.1)
            bound_host, bound_port = self._sock.getsockname()
        except Exception:
            self._sock.close()
            raise

        self.host: str = bound_host
        self.port: int = bound_port

        self._lock = threading.RLock()
        self._seq_counter: int = 0
        self.unacked_buffer: dict[int, PendingTransmission] = {}
        self._ack_events: dict[int, threading.Event] = {}
        self._failed_seqs: set[int] = set()
        self.seen_packets: OrderedDict[tuple[str, int], float] = OrderedDict()

        self._handlers: dict[MsgType, list[PacketHandler]] = {}
        self._global_handlers: list[PacketHandler] = []
        self._ack_handlers: list[PacketHandler] = []
        self._failure_handlers: list[FailureHandler] = []

        self._stop_event = threading.Event()
        self._closed = False
        self._recv_thread: threading.Thread | None = None
        self._retransmit_thread: threading.Thread | None = None

        if auto_start:
            self.start()

    @property
    def local_addr(self) -> Address:
        """Return the bound (host, port) tuple for this socket."""
        return (self.host, self.port)

    def start(self) -> None:
        """Start background receiver and ARQ retransmission daemon threads."""
        with self._lock:
            if self._closed:
                raise RuntimeError("Cannot start a closed ReliableUDPSocket")
            if self._recv_thread is not None and self._recv_thread.is_alive():
                return
            self._stop_event.clear()
            self._recv_thread = threading.Thread(
                target=self._recv_loop,
                name=f"dbp-recv-{self.port}",
                daemon=True,
            )
            self._retransmit_thread = threading.Thread(
                target=self._retransmit_loop,
                name=f"dbp-arq-{self.port}",
                daemon=True,
            )
            self._recv_thread.start()
            self._retransmit_thread.start()

    def close(self) -> None:
        """Stop background threads and close the underlying UDP socket cleanly."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._stop_event.set()
            for evt in self._ack_events.values():
                evt.set()
            self._ack_events.clear()
            self.unacked_buffer.clear()
            try:
                self._sock.close()
            except OSError:
                pass
            recv_t = self._recv_thread
            retx_t = self._retransmit_thread
            self._recv_thread = None
            self._retransmit_thread = None

        current = threading.current_thread()
        if recv_t is not None and recv_t is not current:
            recv_t.join(timeout=1.0)
        if retx_t is not None and retx_t is not current:
            retx_t.join(timeout=1.0)

    def __enter__(self) -> "ReliableUDPSocket":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def register_handler(self, msg_type: MsgType | None, handler: PacketHandler) -> None:
        """Register a callback for a specific MsgType, or None for all non-ACK packets."""
        with self._lock:
            if msg_type is None:
                self._global_handlers.append(handler)
            else:
                self._handlers.setdefault(MsgType(msg_type), []).append(handler)

    def register_ack_handler(self, handler: PacketHandler) -> None:
        """Register a callback invoked when an ACK packet is received."""
        with self._lock:
            self._ack_handlers.append(handler)

    def register_failure_handler(self, handler: FailureHandler) -> None:
        """Register a callback invoked when a reliable transmission exhausts MAX_RETRIES."""
        with self._lock:
            self._failure_handlers.append(handler)

    def _next_seq(self) -> int:
        with self._lock:
            self._seq_counter = (self._seq_counter + 1) & 0xFFFFFFFF
            if self._seq_counter == 0:
                self._seq_counter = 1
            return self._seq_counter

    def _raw_send(self, data: bytes, addr: Address) -> None:
        if len(data) > MAX_UDP_PAYLOAD:
            raise ValueError(
                f"Datagram size {len(data)} exceeds MAX_UDP_PAYLOAD ({MAX_UDP_PAYLOAD})"
            )
        if self._closed:
            return
        if self.simulated_loss_rate > 0.0 and random.random() < self.simulated_loss_rate:
            return
        try:
            self._sock.sendto(data, addr)
        except OSError:
            if not self._closed:
                raise

    def send_unreliable(self, packet: Packet, addr: Address) -> int:
        """Assign a monotonic seq_num (unless ACK) and send once without ARQ tracking."""
        if packet.msg_type != MsgType.ACK:
            packet.seq_num = self._next_seq()
        if not packet.sender_id:
            packet.sender_id = self.sender_id
        self._raw_send(packet.pack(), addr)
        return packet.seq_num

    def send_reliable(
        self,
        packet: Packet,
        addr: Address,
        wait: bool = False,
        timeout: float | None = None,
        on_failure: FailureHandler | None = None,
    ) -> int:
        """Send a DBP packet reliably with ACK tracking and periodic retransmission."""
        if packet.msg_type in (MsgType.ACK, MsgType.HEARTBEAT):
            raise ValueError(f"{packet.msg_type.name} packets must be sent via send_unreliable")

        seq_num = self._next_seq()
        packet.seq_num = seq_num
        if not packet.sender_id:
            packet.sender_id = self.sender_id
        packet_bytes = packet.pack()
        if len(packet_bytes) > MAX_UDP_PAYLOAD:
            raise ValueError(
                f"Datagram size {len(packet_bytes)} exceeds MAX_UDP_PAYLOAD ({MAX_UDP_PAYLOAD})"
            )

        ack_event = threading.Event()
        with self._lock:
            if self._closed:
                raise RuntimeError("Cannot send on a closed ReliableUDPSocket")
            self._failed_seqs.discard(seq_num)
            self._ack_events[seq_num] = ack_event
            self.unacked_buffer[seq_num] = PendingTransmission(
                packet_bytes=packet_bytes,
                addr=addr,
                sent_time=time.monotonic(),
                retries=0,
                on_failure=on_failure,
            )

        self._raw_send(packet_bytes, addr)

        if wait:
            wait_limit = (
                timeout
                if timeout is not None
                else self.ack_timeout * (self.max_retries + 1) + 0.1
            )
            ack_event.wait(timeout=wait_limit)
        return seq_num

    def wait_for_ack(self, seq_num: int, timeout: float | None = None) -> bool:
        """Wait until seq_num is ACKed or fails; returns True if ACKed."""
        with self._lock:
            if seq_num in self._failed_seqs:
                return False
            evt = self._ack_events.get(seq_num)
            if evt is None:
                return seq_num not in self.unacked_buffer
        wait_limit = (
            timeout if timeout is not None else self.ack_timeout * (self.max_retries + 1) + 0.1
        )
        evt.wait(timeout=wait_limit)
        with self._lock:
            return seq_num not in self._failed_seqs and seq_num not in self.unacked_buffer

    def _send_ack(self, seq_num: int, addr: Address) -> None:
        ack_pkt = Packet(
            msg_type=MsgType.ACK,
            seq_num=seq_num,
            sender_id=self.sender_id,
            payload=b"",
        )
        self._raw_send(ack_pkt.pack(), addr)

    def _record_seen_if_new(self, sender_id: str, seq_num: int) -> bool:
        key = (sender_id, seq_num)
        now = time.monotonic()
        with self._lock:
            if key in self.seen_packets:
                self.seen_packets[key] = now
                self.seen_packets.move_to_end(key)
                return False
            self.seen_packets[key] = now
            while len(self.seen_packets) > self._max_seen_packets:
                self.seen_packets.popitem(last=False)
            return True

    def _handle_ack(self, seq_num: int) -> None:
        with self._lock:
            self.unacked_buffer.pop(seq_num, None)
            evt = self._ack_events.pop(seq_num, None)
            if evt is not None:
                evt.set()

    def _dispatch(self, packet: Packet, addr: Address) -> None:
        with self._lock:
            handlers = list(self._handlers.get(packet.msg_type, []))
            handlers.extend(self._global_handlers)
        for handler in handlers:
            try:
                handler(packet, addr)
            except Exception:
                pass

    def _recv_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                data, addr = self._sock.recvfrom(65535)
            except (socket.timeout, ConnectionResetError):
                continue
            except OSError:
                if self._stop_event.is_set() or self._closed:
                    break
                continue

            try:
                packet = Packet.unpack(data)
            except ValueError:
                continue

            if packet.msg_type == MsgType.ACK:
                self._handle_ack(packet.seq_num)
                with self._lock:
                    ack_handlers = list(self._ack_handlers)
                for handler in ack_handlers:
                    try:
                        handler(packet, addr)
                    except Exception:
                        pass
                continue

            if packet.msg_type == MsgType.HEARTBEAT:
                self._dispatch(packet, addr)
                continue

            self._send_ack(packet.seq_num, addr)
            if self._record_seen_if_new(packet.sender_id, packet.seq_num):
                self._dispatch(packet, addr)

    def _retransmit_loop(self) -> None:
        poll_interval = min(0.02, max(0.005, self.ack_timeout / 5.0))
        while not self._stop_event.wait(poll_interval):
            now = time.monotonic()
            to_resend: list[tuple[bytes, Address]] = []
            failed: list[tuple[int, Address, FailureHandler | None]] = []

            with self._lock:
                for seq_num, pending in list(self.unacked_buffer.items()):
                    if now - pending.sent_time < self.ack_timeout:
                        continue
                    if pending.retries < self.max_retries:
                        pending.retries += 1
                        pending.sent_time = now
                        to_resend.append((pending.packet_bytes, pending.addr))
                    else:
                        self.unacked_buffer.pop(seq_num, None)
                        self._failed_seqs.add(seq_num)
                        evt = self._ack_events.pop(seq_num, None)
                        if evt is not None:
                            evt.set()
                        failed.append((seq_num, pending.addr, pending.on_failure))
                global_failures = list(self._failure_handlers) if failed else []

            for payload, addr in to_resend:
                try:
                    self._raw_send(payload, addr)
                except OSError:
                    # Keep the ARQ worker alive when a peer disappears or a
                    # route becomes invalid; its pending packet will time out.
                    continue

            for seq_num, addr, cb in failed:
                if cb is not None:
                    try:
                        cb(seq_num, addr)
                    except Exception:
                        pass
                for g_cb in global_failures:
                    try:
                        g_cb(seq_num, addr)
                    except Exception:
                        pass
