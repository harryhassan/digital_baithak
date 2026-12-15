"""Command parsing and operations for the Digital Baithak terminal client."""

from __future__ import annotations

import json
import os
import shlex
from pathlib import Path
from typing import Callable, TextIO
import uuid

from src.chat.chat_manager import ChatManager
from src.membership.peer_table import PeerTable
from src.storage.chunker import FileChunker
from src.storage.manifest import FileManifest, ManifestRegistry
from src.storage.replica_manager import ReplicaManager
from src.transfer.downloader import MultiSourceDownloader


class CommandProcessor:
    """Translate one input line into a peer operation.

    The processor has no terminal or socket ownership, which keeps command
    behavior straightforward to exercise with fakes in tests.
    """

    HELP = (
        "/help, /status, /peers, /share <filepath>, /files, "
        "/download <file_id> <dest_path>, /dm <peer_id> <text>, /leave, "
        "or type a message to broadcast"
    )

    def __init__(
        self,
        *,
        chat: ChatManager,
        peers: PeerTable,
        registry: ManifestRegistry,
        replicas: ReplicaManager,
        downloader: MultiSourceDownloader,
        chunker: FileChunker | None = None,
        on_leave: Callable[[], None] | None = None,
        output: Callable[[str], None] | None = None,
    ) -> None:
        self.chat = chat
        self.peers = peers
        self.registry = registry
        self.replicas = replicas
        self.downloader = downloader
        self.chunker = chunker or FileChunker()
        self.on_leave = on_leave
        self.output = output or (lambda message: print(message, flush=True))
        self.on_share_progress: Callable[[str, str, int, int, str], None] | None = None

    def execute(self, line: str) -> bool:
        """Execute a line; return ``False`` when the CLI should exit."""
        line = line.strip()
        if not line:
            return True
        if not line.startswith("/"):
            self.chat.send_message(line)
            return True

        try:
            # POSIX shlex treats Windows backslashes as escape characters,
            # which silently turns ``C:\\shared\\file`` into ``C:sharedfile``.
            # Preserve backslashes on Windows while still accepting quoted
            # paths containing spaces.
            parts = shlex.split(line, posix=os.name != "nt")
            if os.name == "nt":
                parts = [
                    part[1:-1]
                    if len(part) >= 2 and part[0] == part[-1] and part[0] in "\"'"
                    else part
                    for part in parts
                ]
        except ValueError as exc:
            self.output(f"Invalid command: {exc}")
            return True
        command, args = parts[0].lower(), parts[1:]
        try:
            if command == "/help":
                self.output(self.HELP)
            elif command == "/status":
                self._show_status()
            elif command == "/peers":
                self._show_peers()
            elif command == "/share":
                self._share(args)
            elif command == "/files":
                self._show_files()
            elif command == "/download":
                self._download(args)
            elif command == "/dm":
                self._dm(args)
            elif command == "/leave":
                if self.on_leave is not None:
                    self.on_leave()
                return False
            else:
                self.output(f"Unknown command {command!r}; use /help")
        except (OSError, ValueError, RuntimeError) as exc:
            self.output(f"Error: {exc}")
        return True

    def _show_status(self) -> None:
        """Print a compact snapshot of the local peer's runtime state."""
        manifest_count = len(json.loads(self.registry.to_json()).get("manifests", []))
        self.output(
            f"peer_id={self.chat.local_peer_id} "
            f"udp_port={self.chat.reliable_socket.port} "
            f"active_peers={len(self.peers.get_active_peers())} "
            f"announced_files={manifest_count} "
            f"ordered_chat_messages={len(self.chat.get_history())}"
        )

    def _show_peers(self) -> None:
        peers = self.peers.get_active_peers()
        if not peers:
            self.output("No active peers.")
            return
        for peer in peers:
            self.output(f"{peer.peer_id}\t{peer.display_name}\t{peer.host}:{peer.port}")

    def _share(self, args: list[str]) -> None:
        if len(args) != 1:
            raise ValueError("usage: /share <filepath>")
        path = Path(args[0]).expanduser()
        if not path.is_file():
            raise ValueError(f"file does not exist: {path}")
        file_id, chunks = self.chunker.split_file(str(path))
        manifest = FileManifest(
            file_id=file_id,
            filename=path.name,
            file_size=path.stat().st_size,
            file_sha256=file_id,
            total_chunks=len(chunks),
            chunk_hashes=[chunk.sha256 for chunk in chunks],
        )
        transfer_id = uuid.uuid4().hex
        completed_bytes = 0

        def report_progress(current: int, total: int, state: str) -> None:
            nonlocal completed_bytes
            completed_bytes = current
            if self.on_share_progress is not None:
                self.on_share_progress(
                    transfer_id,
                    path.name,
                    current,
                    total,
                    state,
                )

        try:
            assignments = self.replicas.replicate_file(
                manifest,
                chunks,
                progress_callback=report_progress,
            )
        except Exception:
            if self.on_share_progress is not None:
                self.on_share_progress(
                    transfer_id,
                    path.name,
                    completed_bytes,
                    manifest.file_size,
                    "failed",
                )
            raise
        self.output(f"Shared {path.name} as {file_id} ({len(assignments)} chunks).")

    def _show_files(self) -> None:
        payload = json.loads(self.registry.to_json())
        manifests = payload.get("manifests", [])
        if not manifests:
            self.output("No shared files.")
            return
        for manifest in manifests:
            counts = [
                len(self.registry.get_chunk_holders(manifest["file_id"], index))
                for index in range(manifest["chunk_count"])
            ]
            self.output(f"{manifest['file_id']}\t{manifest['filename']}\treplicas={counts}")

    def _download(self, args: list[str]) -> None:
        if len(args) != 2:
            raise ValueError("usage: /download <file_id> <dest_path>")
        destination = self.downloader.download_to(args[0], args[1])
        self.output(f"Downloaded {args[0]} to {destination}.")

    def _dm(self, args: list[str]) -> None:
        if len(args) < 2:
            raise ValueError("usage: /dm <peer_id> <text>")
        self.chat.send_private_message(args[0], " ".join(args[1:]))
        self.output(f"Private message sent to {args[0]}.")

