"""Serverless UDP LAN broadcast and optional bootstrap peer discovery (DBP v1)."""

import ctypes
import ipaddress
import socket
import struct
import sys
import threading
import time
from typing import Callable, Iterable

from src.membership.peer_table import PeerInfo, PeerTable
from src.protocol.constants import MsgType
from src.protocol.packet import Packet
from src.protocol.reliable_udp import Address, ReliableUDPSocket

DEFAULT_DISCOVERY_PORTS: tuple[int, ...] = tuple(range(9001, 9011))


def _resolve_advertise_host(bound_host: str) -> str:
    """Resolve a routable IPv4 host string when socket is bound to 0.0.0.0."""
    if bound_host and bound_host != "0.0.0.0":
        return bound_host
    probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        probe.connect(("8.8.8.8", 80))
        local_ip = probe.getsockname()[0]
        return local_ip or "127.0.0.1"
    except OSError:
        return "127.0.0.1"
    finally:
        probe.close()


def _get_broadcast_targets(broadcast_host: str) -> list[str]:
    """Return limited and directed IPv4 broadcast targets for multi-adapter LANs."""
    if broadcast_host != "255.255.255.255":
        return [broadcast_host]

    targets: list[str] = ["255.255.255.255"]
    seen: set[str] = set(targets)

    def _add(addr: str) -> None:
        if addr and addr not in ("0.0.0.0", "255.255.255.255") and addr not in seen:
            seen.add(addr)
            targets.append(addr)

    if sys.platform == "win32":
        try:
            class _MIB_IPADDRROW(ctypes.Structure):
                _fields_ = [
                    ("dwAddr", ctypes.c_uint32),
                    ("dwIndex", ctypes.c_uint32),
                    ("dwMask", ctypes.c_uint32),
                    ("dwBCastAddr", ctypes.c_uint32),
                    ("dwReasmSize", ctypes.c_uint32),
                    ("unused1", ctypes.c_uint16),
                    ("wType", ctypes.c_uint16),
                ]

            iphlpapi = ctypes.windll.iphlpapi
            size = ctypes.c_uint32(0)
            # First call queries the required buffer size (returns ERROR_INSUFFICIENT_BUFFER = 122).
            ret = iphlpapi.GetIpAddrTable(None, ctypes.byref(size), False)
            if ret == 122 and size.value >= ctypes.sizeof(ctypes.c_uint32):
                buf = ctypes.create_string_buffer(size.value)
                ret = iphlpapi.GetIpAddrTable(buf, ctypes.byref(size), False)
                if ret == 0:
                    num_entries = ctypes.c_uint32.from_buffer(buf, 0).value
                    row_size = ctypes.sizeof(_MIB_IPADDRROW)
                    offset = ctypes.sizeof(ctypes.c_uint32)
                    for i in range(num_entries):
                        if offset + row_size > len(buf):
                            break
                        row = _MIB_IPADDRROW.from_buffer(buf, offset)
                        offset += row_size
                        ip = ipaddress.IPv4Address(
                            socket.inet_ntoa(struct.pack("=I", row.dwAddr))
                        )
                        mask = ipaddress.IPv4Address(
                            socket.inet_ntoa(struct.pack("=I", row.dwMask))
                        )
                        mask_int = int(mask)
                        if (
                            ip.is_loopback
                            or ip.is_link_local
                            or int(ip) == 0
                            or mask_int in (0, 0xFFFFFFFF)
                        ):
                            continue
                        bcast = ipaddress.IPv4Address(int(ip) | (~mask_int & 0xFFFFFFFF))
                        _add(str(bcast))
        except Exception:
            pass

    if len(targets) == 1:
        try:
            local_ip = ipaddress.IPv4Address(_resolve_advertise_host("0.0.0.0"))
            if local_ip.is_private and not local_ip.is_loopback and not local_ip.is_link_local:
                bcast = ipaddress.IPv4Address((int(local_ip) & 0xFFFFFF00) | 0xFF)
                _add(str(bcast))
        except ValueError:
            pass

    return targets


class PeerDiscovery:
    """Discovers peers via LAN UDP broadcast, gossip, and optional bootstrap JOIN/PEER_LIST."""

    def __init__(
        self,
        transport: ReliableUDPSocket,
        peer_table: PeerTable,
        display_name: str | None = None,
        advertise_host: str | None = None,
        port_range: Iterable[int] = DEFAULT_DISCOVERY_PORTS,
        bootstrap_addr: Address | None = None,
        broadcast_host: str = "255.255.255.255",
        on_peer_joined: Callable[[PeerInfo], None] | None = None,
    ) -> None:
        self.transport = transport
        self.peer_table = peer_table
        self.peer_id: str = transport.sender_id
        self.display_name: str = display_name or self.peer_id
        self.advertise_host: str = advertise_host or _resolve_advertise_host(transport.host)
        self.port_range: tuple[int, ...] = tuple(port_range)
        self.bootstrap_addr: Address | None = bootstrap_addr
        self.broadcast_host: str = broadcast_host
        self._on_peer_joined = on_peer_joined

        self._lock = threading.RLock()
        self._join_cooldown: dict[Address, float] = {}
        self._recently_left: dict[str, float] = {}
        self._tombstone_ttl: float = 15.0
        self._stop_event = threading.Event()
        self._periodic_thread: threading.Thread | None = None

        self.transport.register_handler(None, self._refresh_liveness)
        if hasattr(self.transport, "register_ack_handler"):
            self.transport.register_ack_handler(self._refresh_ack_liveness)
        self.transport.register_handler(MsgType.JOIN, self._handle_join)
        self.transport.register_handler(MsgType.PEER_LIST, self._handle_peer_list)

    def self_info(self) -> PeerInfo:
        """Return PeerInfo describing this local node's advertised identity and endpoint."""
        return PeerInfo(
            peer_id=self.peer_id,
            host=self.advertise_host,
            port=self.transport.port,
            display_name=self.display_name,
        )

    def note_peer_left(self, peer_id: str) -> None:
        """Record a short tombstone so stale gossip does not immediately resurrect a dead peer."""
        if not peer_id or peer_id == self.peer_id:
            return
        with self._lock:
            self._recently_left[peer_id] = time.monotonic()

    def _is_recently_left(self, peer_id: str) -> bool:
        now = time.monotonic()
        with self._lock:
            expired = [
                pid
                for pid, left_at in self._recently_left.items()
                if now - left_at >= self._tombstone_ttl
            ]
            for pid in expired:
                self._recently_left.pop(pid, None)
            left_at = self._recently_left.get(peer_id)
            return left_at is not None and (now - left_at) < self._tombstone_ttl

    def _clear_recently_left(self, peer_id: str) -> None:
        with self._lock:
            self._recently_left.pop(peer_id, None)

    def _self_addrs(self) -> set[Address]:
        return {
            self.transport.local_addr,
            (self.advertise_host, self.transport.port),
            ("127.0.0.1", self.transport.port),
        }

    def _send_join_to(
        self,
        target_addr: Address,
        *,
        reliable: bool = True,
        cooldown: float = 2.0,
    ) -> None:
        if target_addr in self._self_addrs():
            return
        now = time.monotonic()
        with self._lock:
            last_sent = self._join_cooldown.get(target_addr)
            if last_sent is not None and (now - last_sent) < cooldown:
                return
            self._join_cooldown[target_addr] = now
        pkt = Packet.from_json(MsgType.JOIN, 0, self.peer_id, self.self_info().to_dict())
        try:
            if reliable:
                self.transport.send_reliable(pkt, target_addr)
            else:
                self.transport.send_unreliable(pkt, target_addr)
        except (OSError, RuntimeError):
            pass

    def discover(
        self,
        bootstrap_addr: Address | None = None,
        broadcast: bool = True,
        wait_for_bootstrap: bool = False,
    ) -> None:
        """Announce JOIN across LAN broadcast ports and/or an optional bootstrap peer."""
        join_payload = self.self_info().to_dict()

        if broadcast:
            targets = _get_broadcast_targets(self.broadcast_host)
            for target_host in targets:
                for target_port in self.port_range:
                    if target_port == self.transport.port and target_host in (
                        "127.0.0.1",
                        "localhost",
                    ):
                        continue
                    pkt = Packet.from_json(MsgType.JOIN, 0, self.peer_id, join_payload)
                    try:
                        self.transport.send_unreliable(pkt, (target_host, target_port))
                    except OSError:
                        continue

        target_bootstrap = bootstrap_addr or self.bootstrap_addr
        if target_bootstrap is not None and target_bootstrap not in self._self_addrs():
            pkt = Packet.from_json(MsgType.JOIN, 0, self.peer_id, join_payload)
            try:
                self.transport.send_reliable(pkt, target_bootstrap, wait=wait_for_bootstrap)
            except (OSError, RuntimeError):
                pass

    def gossip_peer_list_once(self) -> None:
        """Share the current peer view with each known active peer over UDP."""
        peers_snapshot = [
            self.self_info().to_dict(),
            *self.peer_table.to_dict_list(),
        ]
        for peer in self.peer_table.get_active_peers(
            exclude_peer_id=self.peer_id,
            include_suspect=True,
        ):
            filtered = [entry for entry in peers_snapshot if entry["peer_id"] != peer.peer_id]
            pkt = Packet.from_json(
                MsgType.PEER_LIST,
                0,
                self.peer_id,
                {"peers": filtered},
            )
            try:
                self.transport.send_unreliable(pkt, peer.address)
            except (OSError, RuntimeError):
                continue

    def start_periodic_discovery(self, interval: float = 5.0) -> None:
        """Start background periodic broadcast re-announce and peer-list gossip."""
        if interval <= 0:
            raise ValueError("interval must be positive")
        with self._lock:
            if self._periodic_thread is not None and self._periodic_thread.is_alive():
                return
            self._stop_event.clear()
            self._periodic_thread = threading.Thread(
                target=self._periodic_loop,
                args=(interval,),
                name=f"dbp-disc-{self.transport.port}",
                daemon=True,
            )
            self._periodic_thread.start()

    def stop(self) -> None:
        """Stop background periodic discovery cleanly."""
        with self._lock:
            self._stop_event.set()
            thread = self._periodic_thread
            self._periodic_thread = None
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=1.0)

    def _periodic_loop(self, interval: float) -> None:
        while not self._stop_event.wait(interval):
            try:
                self.discover(broadcast=True)
                self.gossip_peer_list_once()
            except (OSError, RuntimeError):
                continue

    def _refresh_ack_liveness(self, packet: Packet, _addr: Address) -> None:
        if packet.sender_id and packet.sender_id != self.peer_id:
            self.peer_table.touch_peer(packet.sender_id)

    def _refresh_liveness(self, packet: Packet, addr: Address) -> None:
        if not packet.sender_id or packet.sender_id == self.peer_id:
            return
        if self.peer_table.touch_peer(packet.sender_id):
            return
        if packet.msg_type not in (MsgType.JOIN, MsgType.PEER_LIST, MsgType.LEAVE):
            self._send_join_to(addr, reliable=True)

    def _upsert_and_notify(
        self,
        peer_id: str,
        host: str,
        port: int,
        display_name: str,
    ) -> bool:
        if not peer_id or peer_id == self.peer_id:
            return False
        is_new = peer_id not in self.peer_table
        info = self.peer_table.upsert_peer(
            peer_id=peer_id,
            host=host,
            port=port,
            display_name=display_name,
        )
        if is_new and self._on_peer_joined is not None:
            try:
                self._on_peer_joined(info)
            except Exception:
                pass
        return is_new

    def _handle_join(self, packet: Packet, addr: Address) -> None:
        try:
            payload = packet.json_payload()
        except ValueError:
            return

        peer_id = str(payload.get("peer_id") or packet.sender_id).strip()
        if not peer_id or peer_id == self.peer_id:
            return

        raw_host = str(payload.get("host") or addr[0]).strip()
        peer_host = addr[0] if addr[0] and addr[0] != "0.0.0.0" else raw_host
        if peer_host in ("", "0.0.0.0"):
            return
        raw_port = payload.get("port", addr[1])
        if isinstance(raw_port, bool) or not isinstance(raw_port, int) or not 1 <= raw_port <= 65535:
            return
        display_name = str(payload.get("display_name") or peer_id)

        self._clear_recently_left(peer_id)
        self._upsert_and_notify(
            peer_id=peer_id,
            host=peer_host,
            port=raw_port,
            display_name=display_name,
        )

        peers_snapshot = [
            self.self_info().to_dict(),
            *self.peer_table.to_dict_list(exclude_peer_id=peer_id),
        ]
        reply = Packet.from_json(
            MsgType.PEER_LIST,
            0,
            self.peer_id,
            {"peers": peers_snapshot},
        )
        try:
            self.transport.send_reliable(reply, (peer_host, raw_port))
        except (OSError, RuntimeError):
            pass

    def _handle_peer_list(self, packet: Packet, addr: Address) -> None:
        try:
            payload = packet.json_payload()
        except ValueError:
            return

        peers = payload.get("peers")
        if not isinstance(peers, list):
            return

        for entry in peers:
            if not isinstance(entry, dict):
                continue
            peer_id = str(entry.get("peer_id") or "").strip()
            if not peer_id or peer_id == self.peer_id:
                continue
            raw_host = str(entry.get("host") or "").strip()
            raw_port = entry.get("port")
            if isinstance(raw_port, bool) or not isinstance(raw_port, int) or not 1 <= raw_port <= 65535:
                continue
            display_name = str(entry.get("display_name") or peer_id)

            if peer_id == packet.sender_id:
                peer_host = addr[0] if addr[0] and addr[0] != "0.0.0.0" else raw_host
                if peer_host in ("", "0.0.0.0"):
                    continue
                self._clear_recently_left(peer_id)
                self._upsert_and_notify(
                    peer_id=peer_id,
                    host=peer_host,
                    port=raw_port,
                    display_name=display_name,
                )
            else:
                if raw_host in ("", "0.0.0.0"):
                    continue
                if raw_host == "127.0.0.1" and addr[0] != "127.0.0.1":
                    continue
                peer_host = raw_host
                if self._is_recently_left(peer_id):
                    self._send_join_to((peer_host, raw_port), reliable=False)
                    continue
                is_new = self._upsert_and_notify(
                    peer_id=peer_id,
                    host=peer_host,
                    port=raw_port,
                    display_name=display_name,
                )
                if is_new:
                    self._send_join_to((peer_host, raw_port), reliable=True)
