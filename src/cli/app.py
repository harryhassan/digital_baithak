"""Interactive command-line peer for Digital Baithak."""

from __future__ import annotations

import argparse
import math
from pathlib import Path
import sys
import struct
import threading
from typing import Iterable, TextIO

from src.chat.chat_manager import ChatManager, Message
from src.membership.discovery import PeerDiscovery
from src.membership.heartbeat import HeartbeatMonitor
from src.membership.peer_table import PeerInfo, PeerTable
from src.protocol.constants import HEADER_SIZE, MAX_UDP_DATAGRAM_SIZE, MAX_UDP_PAYLOAD, MsgType
from src.protocol.packet import Packet
from src.protocol.reliable_udp import Address, ReliableUDPSocket
from src.storage.chunker import FileChunker
from src.storage.manifest import ManifestRegistry
from src.storage.replica_manager import ReplicaManager
from src.transfer.downloader import MultiSourceDownloader
from src.transfer.fault_handler import DownloadFaultHandler

from .commands import CommandProcessor


_FRAGMENT_HEADER = struct.Struct("!32sI32sI16sHHII")
_MAX_FRAGMENT_DATA = min(MAX_UDP_PAYLOAD, MAX_UDP_DATAGRAM_SIZE) - HEADER_SIZE - _FRAGMENT_HEADER.size


class _DownloaderChunker:
    """Adapt the downloader's byte-oriented reassembly contract to FileChunker."""

    @staticmethod
    def reassemble_file(chunks: list[bytes]) -> bytes:
        return b"".join(chunks)


class _PeerAwareManifestRegistry:
    """Adapt manifest holder IDs to downloader peer endpoint records."""

    def __init__(
        self,
        registry: ManifestRegistry,
        peer_table: PeerTable,
        local_peer_id: str,
        local_port: int,
    ) -> None:
        self._registry = registry
        self._peer_table = peer_table
        self._local_peer_id = local_peer_id
        self._local_peer = PeerInfo(local_peer_id, "127.0.0.1", local_port, "this device")

    def get_manifest(self, file_id: str):
        return self._registry.get_manifest(file_id)

    def get_chunk_holders(self, file_id: str, chunk_index: int):
        active_peers = {
            peer.peer_id.rstrip("\x00").upper(): peer
            for peer in self._peer_table.get_active_peers()
        }
        local_id = self._local_peer_id.rstrip("\x00").upper()

        holders = []
        for peer_id in self._registry.get_chunk_holders(file_id, chunk_index):
            normalized_id = peer_id.rstrip("\x00").upper()
            if normalized_id == local_id:
                holders.append(self._local_peer)
                continue

            peer = active_peers.get(normalized_id)
            if peer is not None:
                holders.append(peer)

        return tuple(holders)

    def remove_peer_from_all(self, peer_id: str) -> None:
        self._registry.remove_peer_from_all(peer_id)

    def get_under_replicated_chunks(self, min_replicas: int = 2):
        return self._registry.get_under_replicated_chunks(min_replicas)

    def add_chunk_holder(self, file_id: str, chunk_index: int, peer_id: str) -> None:
        self._registry.add_chunk_holder(file_id, chunk_index, peer_id)


class PeerCLI:
    """Own the peer services and expose a small interactive terminal loop."""

    def __init__(
        self,
        *,
        port: int = 9001,
        name: str | None = None,
        bootstrap: Address | None = None,
        shared_dir: str | Path = "shared",
        transport: ReliableUDPSocket | None = None,
        output: TextIO | None = None,
    ) -> None:
        self.output_stream = output or sys.stdout
        self._interactive_output = output is None and bool(self.output_stream.isatty())
        self.prompt = "db> "
        self._output_lock = threading.RLock()
        self._sync_lock = threading.Lock()
        self._syncing_peers: set[str] = set()
        self._stopped = False
        self.shared_dir = Path(shared_dir).expanduser()
        self.shared_dir.mkdir(parents=True, exist_ok=True)

        self.transport = transport or ReliableUDPSocket(port=port)
        self.peer_table = PeerTable()
        self.on_transfer_status = None
        self.registry = ManifestRegistry()
        self.download_registry = _PeerAwareManifestRegistry(
            self.registry, self.peer_table, self.transport.sender_id, self.transport.port
        )
        self.chunker = FileChunker()
        self.heartbeat = HeartbeatMonitor(
            self.transport,
            self.peer_table,
            peer_timeout=12.0,
            on_peer_left=self._on_peer_left,
        )
        self.replicas = ReplicaManager(
            self.transport,
            self.peer_table,
            self.registry,
            chunk_store={},
        )
        self.transport.register_handler(MsgType.CHUNK_REQUEST, self._handle_chunk_request)
        self.transport.register_handler(MsgType.TRANSFER_STATUS, self._handle_transfer_status)
        self.fault_handler = DownloadFaultHandler(
            self.download_registry,
            self.heartbeat,
            local_peer_id=self.transport.sender_id,
            peer_table=self.peer_table,
            chunk_store=self.replicas.chunk_store,
            transport=self.transport,
        )
        self.discovery = PeerDiscovery(
            self.transport,
            self.peer_table,
            display_name=name,
            bootstrap_addr=bootstrap,
            on_peer_joined=self._on_peer_joined,
        )
        self.chat = ChatManager(
            self.transport,
            self.peer_table,
            on_message_delivered=self._on_message,
        )
        self.downloader = MultiSourceDownloader(
            self.transport,
            self.download_registry,
            _DownloaderChunker(),
            fault_handler=self.fault_handler,
        )
        self.commands = CommandProcessor(
            chat=self.chat,
            peers=self.peer_table,
            registry=self.registry,
            replicas=self.replicas,
            downloader=self.downloader,
            chunker=self.chunker,
            on_leave=self.stop,
            output=self.write_line,
        )

    def broadcast_transfer_status(
        self,
        transfer_id: str,
        filename: str,
        completed_bytes: int,
        total_bytes: int,
        state: str,
    ) -> None:
        """Notify active peers about local upload progress using best-effort UDP."""
        payload = {
            "transfer_id": transfer_id,
            "filename": filename,
            "direction": "upload",
            "state": state,
            "completed_bytes": completed_bytes,
            "total_bytes": total_bytes,
        }
        for peer in self.peer_table.get_active_peers(exclude_peer_id=self.transport.sender_id):
            try:
                self.transport.send_unreliable(
                    Packet.from_json(MsgType.TRANSFER_STATUS, 0, self.transport.sender_id, payload),
                    peer.address,
                )
            except (OSError, RuntimeError, ValueError):
                continue

    def start(self) -> None:
        """Announce this peer to the LAN and optional bootstrap peer."""
        self.discovery.discover()
        self.discovery.start_periodic_discovery(interval=5.0)

    def run(self, lines: Iterable[str] | None = None) -> None:
        """Run commands from an iterable, or from the interactive terminal."""
        self.start()
        try:
            source = lines if lines is not None else self._interactive_lines()
            for line in source:
                if self._stopped or not self.commands.execute(line):
                    break
        except (EOFError, KeyboardInterrupt):
            self.write_line("Leaving group.")
        finally:
            self.stop()

    def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        self.discovery.stop()
        self.heartbeat.send_leave(wait=True)
        self.downloader.close()
        self.heartbeat.close()
        self.transport.close()

    def write_line(self, message: str) -> None:
        with self._output_lock:
            if self._interactive_output:
                # Clear the partially typed input, print the asynchronous
                # notice, and restore the prompt for the next terminal input.
                self.output_stream.write(f"\r\033[K{message}\n{self.prompt}")
                self.output_stream.flush()
            else:
                self.output_stream.write(message + "\n")
                self.output_stream.flush()

    def _interactive_lines(self) -> Iterable[str]:
        while not self._stopped:
            try:
                yield input(self.prompt)
            except EOFError:
                return

    def _on_message(self, message: Message) -> None:
        sender = message.get("sender_id", "peer")
        text = message.get("text", message.get("message", ""))
        prefix = "DM" if message.get("private") else "CHAT"
        self.write_line(f"[{prefix} {sender}] {text}")

    def _on_peer_joined(self, info: PeerInfo) -> None:
        if self._stopped:
            return
        with self._sync_lock:
            if info.peer_id in self._syncing_peers:
                return
            self._syncing_peers.add(info.peer_id)
        threading.Thread(
            target=self._sync_peer_background,
            args=(info,),
            name=f"dbp-sync-{info.peer_id}",
            daemon=True,
        ).start()

    def _sync_peer_background(self, info: PeerInfo) -> None:
        try:
            if not self._stopped:
                self.replicas.on_peer_joined(info)
        except Exception:
            pass
        finally:
            with self._sync_lock:
                self._syncing_peers.discard(info.peer_id)

    def _on_peer_left(self, peer_id: str) -> None:
        self.discovery.note_peer_left(peer_id)
        self.chat.fifo_queue.reset_sender(peer_id)
        self.registry.remove_peer_from_all(peer_id)
        self.write_line(f"Peer left: {peer_id}")

    def _handle_chunk_request(self, packet: Packet, address: Address) -> None:
        """Serve locally stored chunks using the DBP fragment envelope."""
        try:
            request = packet.json_payload()
            file_id = str(request["file_id"]).lower()
            chunk_index = int(request["chunk_index"])
            chunk = self.replicas.get_chunk(file_id, chunk_index)
            if chunk is None:
                return
            transfer_id = bytes.fromhex(request["transfer_id"])
            digest = bytes.fromhex(request["chunk_sha256"])
            fragment_count = math.ceil(len(chunk) / _MAX_FRAGMENT_DATA)
            for fragment_index in range(fragment_count):
                offset = fragment_index * _MAX_FRAGMENT_DATA
                fragment = chunk[offset : offset + _MAX_FRAGMENT_DATA]
                envelope = _FRAGMENT_HEADER.pack(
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
                response = Packet(
                    msg_type=MsgType.CHUNK_DATA,
                    seq_num=0,
                    sender_id=self.transport.sender_id,
                    payload=envelope + fragment,
                )
                self.transport.send_reliable(response, address)
        except (KeyError, TypeError, ValueError, OSError, RuntimeError):
            return

    def _handle_transfer_status(self, packet: Packet, _address: Address) -> None:
        """Validate remote upload activity before exposing it to a UI callback."""
        try:
            payload = packet.json_payload()
            transfer_id = payload["transfer_id"]
            filename = payload["filename"]
            direction = payload["direction"]
            state = payload["state"]
            completed = payload["completed_bytes"]
            total = payload["total_bytes"]
            if (
                not isinstance(transfer_id, str)
                or not transfer_id
                or not isinstance(filename, str)
                or not filename
                or direction != "upload"
                or state not in {"uploading", "retrying", "completed", "failed"}
                or isinstance(completed, bool)
                or not isinstance(completed, int)
                or isinstance(total, bool)
                or not isinstance(total, int)
                or total < 0
                or not 0 <= completed <= total
            ):
                return
        except (KeyError, TypeError, ValueError):
            return
        if self.on_transfer_status is not None:
            self.on_transfer_status(
                {
                    "sender_id": packet.sender_id,
                    "transfer_id": transfer_id,
                    "filename": filename,
                    "direction": direction,
                    "state": state,
                    "completed_bytes": completed,
                    "total_bytes": total,
                }
            )


def _parse_bootstrap(value: str) -> Address:
    host, separator, raw_port = value.rpartition(":")
    if not separator or not host:
        raise argparse.ArgumentTypeError("bootstrap must be HOST:PORT")
    try:
        port = int(raw_port)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("bootstrap port must be an integer") from exc
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("bootstrap port must be in 1..65535")
    return host, port


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Digital Baithak interactive peer")
    parser.add_argument("--port", type=int, default=9001)
    parser.add_argument("--name", default=None)
    parser.add_argument("--bootstrap", type=_parse_bootstrap, default=None)
    parser.add_argument("--shared-dir", default="shared")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    PeerCLI(
        port=args.port,
        name=args.name,
        bootstrap=args.bootstrap,
        shared_dir=args.shared_dir,
    ).run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
