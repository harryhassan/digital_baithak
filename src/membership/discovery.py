"""Serverless UDP LAN broadcast and optional bootstrap peer discovery (DBP v1)."""

import socket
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


class PeerDiscovery:
    """Discovers peers via LAN UDP broadcast and optional bootstrap JOIN/PEER_LIST exchange."""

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

        self.transport.register_handler(None, self._refresh_liveness)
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

    def discover(
        self,
        bootstrap_addr: Address | None = None,
        broadcast: bool = True,
        wait_for_bootstrap: bool = False,
    ) -> None:
        """Announce JOIN across LAN broadcast ports and/or an optional bootstrap peer."""
        join_payload = self.self_info().to_dict()

        if broadcast:
            for target_port in self.port_range:
                if target_port == self.transport.port and self.broadcast_host in (
                    "127.0.0.1",
                    "localhost",
                ):
                    continue
                pkt = Packet.from_json(MsgType.JOIN, 0, self.peer_id, join_payload)
                try:
                    self.transport.send_unreliable(pkt, (self.broadcast_host, target_port))
                except OSError:
                    continue

        target_bootstrap = bootstrap_addr or self.bootstrap_addr
        self_addrs = {
            self.transport.local_addr,
            (self.advertise_host, self.transport.port),
            ("127.0.0.1", self.transport.port),
        }
        if target_bootstrap is not None and target_bootstrap not in self_addrs:
            pkt = Packet.from_json(MsgType.JOIN, 0, self.peer_id, join_payload)
            try:
                self.transport.send_reliable(pkt, target_bootstrap, wait=wait_for_bootstrap)
            except (OSError, RuntimeError):
                pass

    def _refresh_liveness(self, packet: Packet, _addr: Address) -> None:
        if packet.sender_id and packet.sender_id != self.peer_id:
            self.peer_table.touch_peer(packet.sender_id)

    def _upsert_and_notify(
        self,
        peer_id: str,
        host: str,
        port: int,
        display_name: str,
    ) -> None:
        if not peer_id or peer_id == self.peer_id:
            return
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

    def _handle_join(self, packet: Packet, addr: Address) -> None:
        try:
            payload = packet.json_payload()
        except ValueError:
            return

        peer_id = str(payload.get("peer_id") or packet.sender_id).strip()
        if not peer_id or peer_id == self.peer_id:
            return

        raw_host = str(payload.get("host") or addr[0]).strip()
        peer_host = addr[0] if raw_host in ("", "0.0.0.0") else raw_host
        raw_port = payload.get("port", addr[1])
        if isinstance(raw_port, bool) or not isinstance(raw_port, int) or not 1 <= raw_port <= 65535:
            return
        display_name = str(payload.get("display_name") or peer_id)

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
            raw_host = str(entry.get("host") or addr[0]).strip()
            peer_host = addr[0] if raw_host in ("", "0.0.0.0") else raw_host
            raw_port = entry.get("port")
            if isinstance(raw_port, bool) or not isinstance(raw_port, int) or not 1 <= raw_port <= 65535:
                continue
            display_name = str(entry.get("display_name") or peer_id)
            self._upsert_and_notify(
                peer_id=peer_id,
                host=peer_host,
                port=raw_port,
                display_name=display_name,
            )
