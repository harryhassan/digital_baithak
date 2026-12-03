"""Interactive command-line peer for Digital Baithak."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys
import threading
from typing import Iterable, TextIO

from src.chat.chat_manager import ChatManager, Message
from src.membership.discovery import PeerDiscovery
from src.membership.heartbeat import HeartbeatMonitor
from src.membership.peer_table import PeerTable
from src.protocol.reliable_udp import Address, ReliableUDPSocket
from src.storage.chunker import FileChunker
from src.storage.manifest import ManifestRegistry
from src.storage.replica_manager import ReplicaManager
from src.transfer.downloader import MultiSourceDownloader
from src.transfer.fault_handler import DownloadFaultHandler

from .commands import CommandProcessor


class _DownloaderChunker:
    """Adapt the downloader's byte-oriented reassembly contract to FileChunker."""

    @staticmethod
    def reassemble_file(chunks: list[bytes]) -> bytes:
        return b"".join(chunks)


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
        self._stopped = False
        self.shared_dir = Path(shared_dir).expanduser()
        self.shared_dir.mkdir(parents=True, exist_ok=True)

        self.transport = transport or ReliableUDPSocket(port=port)
        self.peer_table = PeerTable()
        self.registry = ManifestRegistry()
        self.chunker = FileChunker()
        self.heartbeat = HeartbeatMonitor(
            self.transport,
            self.peer_table,
            on_peer_left=self._on_peer_left,
        )
        self.replicas = ReplicaManager(
            self.transport,
            self.peer_table,
            self.registry,
            chunk_store={},
        )
        self.fault_handler = DownloadFaultHandler(
            self.registry,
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
            on_peer_joined=self.replicas.on_peer_joined,
        )
        self.chat = ChatManager(
            self.transport,
            self.peer_table,
            on_message_delivered=self._on_message,
        )
        self.downloader = MultiSourceDownloader(
            self.transport,
            self.registry,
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

    def start(self) -> None:
        """Announce this peer to the LAN and optional bootstrap peer."""
        self.discovery.discover()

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

    def _on_peer_left(self, peer_id: str) -> None:
        self.registry.remove_peer_from_all(peer_id)
        self.write_line(f"Peer left: {peer_id}")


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
