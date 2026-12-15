"""Parallel, multi-source DBP v1 chunk downloader.

The storage package is still being developed on a separate branch. The small
Protocols in this module describe the public boundary expected from storage and
the reliable UDP transport, so importing the transfer package does not depend
on storage implementation details.
"""

from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
import hashlib
from pathlib import Path
import struct
import threading
import time
from typing import Callable, Protocol, Sequence
import uuid

from src.protocol.constants import (
    CHUNK_SIZE,
    HEADER_SIZE,
    MAX_UDP_DATAGRAM_SIZE,
    MAX_UDP_PAYLOAD,
    MsgType,
)
from src.protocol.packet import Packet
from src.transfer.fault_handler import DownloadFaultHandler

Address = tuple[str, int]
ChunkDataHandler = Callable[[Packet, Address], None]

_FRAGMENT_HEADER = struct.Struct("!32sI32sI16sHHII")
_FRAGMENT_HEADER_SIZE = _FRAGMENT_HEADER.size
_MAX_FRAGMENT_DATA = min(MAX_UDP_PAYLOAD, MAX_UDP_DATAGRAM_SIZE) - HEADER_SIZE - _FRAGMENT_HEADER_SIZE


class ChunkSource(Protocol):
    """A peer endpoint that stores one or more chunks."""

    peer_id: str
    address: Address


class FileManifest(Protocol):
    """Storage manifest fields consumed by the downloader."""

    file_id: str
    size: int
    chunk_size: int
    chunk_hashes: Sequence[str]
    file_sha256: str


class ManifestRegistry(Protocol):
    """Read-only view of file manifests and chunk replica locations."""

    def get_manifest(self, file_id: str) -> FileManifest | None:
        """Return the manifest for ``file_id``, or ``None`` if it is unknown."""

    def get_chunk_holders(self, file_id: str, chunk_index: int) -> Sequence[ChunkSource]:
        """Return every known peer holding the indexed chunk."""


class ReliableTransport(Protocol):
    """Subset of ReliableUDPSocket used by the transfer layer."""

    sender_id: str

    def register_handler(self, msg_type: MsgType | None, handler: ChunkDataHandler) -> None:
        """Register a callback for one DBP message type."""

    def send_reliable(
        self,
        packet: Packet,
        addr: Address,
        wait: bool = False,
        timeout: float | None = None,
        on_failure: Callable[[int, Address], None] | None = None,
    ) -> int:
        """Send a reliable packet and return its assigned sequence number."""

    def wait_for_ack(self, seq_num: int, timeout: float | None = None) -> bool:
        """Wait for a packet ACK, returning whether it arrived in time."""


class FileChunker(Protocol):
    """Storage reassembly interface, kept structural to avoid a hard import."""

    def reassemble_file(self, chunks: Sequence[bytes]) -> bytes:
        """Reassemble ordered, verified chunks into the complete file bytes."""


class DownloadError(RuntimeError):
    """Raised when a file cannot be downloaded or verified."""


class ChunkDownloadError(DownloadError):
    """Raised when a chunk cannot be obtained from any advertised holder."""


@dataclass
class _PendingChunk:
    """Thread-safe fragment accumulator for one source attempt."""

    transfer_id: bytes
    file_id: bytes
    chunk_index: int
    chunk_digest: bytes
    chunk_length: int
    source_peer_id: str
    source_address: Address
    event: threading.Event = field(default_factory=threading.Event)
    fragments: dict[int, tuple[int, bytes]] = field(default_factory=dict)
    fragment_count: int | None = None
    error: Exception | None = None


class MultiSourceDownloader:
    """Download and verify a manifest's chunks from parallel replica peers.

    ``ManifestRegistry`` must implement ``get_manifest`` and
    ``get_chunk_holders``. ``FileChunker`` is an injected implementation of the
    storage package's ``reassemble_file`` interface; no storage import is
    required while that package is under development.
    """

    def __init__(
        self,
        transport: ReliableTransport,
        manifest_registry: ManifestRegistry,
        file_chunker: FileChunker,
        *,
        request_timeout: float = 2.5,
        response_timeout: float = 2.5,
        fault_handler: DownloadFaultHandler | None = None,
    ) -> None:
        if request_timeout <= 0 or response_timeout <= 0:
            raise ValueError("request_timeout and response_timeout must be positive")
        self._transport = transport
        self._registry = manifest_registry
        self._chunker = file_chunker
        self._request_timeout = request_timeout
        self._response_timeout = response_timeout
        self._fault_handler = fault_handler
        self._pending_lock = threading.Lock()
        self._pending: dict[bytes, _PendingChunk] = {}
        self._closed = False
        self._transport.register_handler(MsgType.CHUNK_DATA, self._handle_chunk_data)

    def download(self, file_id: str) -> bytes:
        """Download a complete file, verifying every chunk and the file hash."""
        manifest = self._registry.get_manifest(file_id)
        if manifest is None:
            raise DownloadError(f"No manifest is known for file {file_id!r}")
        self._validate_manifest(file_id, manifest)

        chunk_count = len(manifest.chunk_hashes)
        if chunk_count == 0:
            data = self._chunker.reassemble_file(())
            self._verify_file(data, manifest)
            return data

        holders_by_chunk: dict[int, tuple[ChunkSource, ...]] = {}
        for chunk_index in range(chunk_count):
            holders = self._unique_holders(
                self._registry.get_chunk_holders(file_id, chunk_index)
            )
            if not holders:
                raise ChunkDownloadError(
                    f"No replica peers are known for chunk {chunk_index} of {file_id}"
                )
            holders_by_chunk[chunk_index] = holders

        all_source_ids = {
            self._canonical_peer_id(source.peer_id)
            for holders in holders_by_chunk.values()
            for source in holders
        }
        if chunk_count >= 2 and len(all_source_ids) < 2:
            raise DownloadError(
                "A multi-chunk download requires replicas on at least two distinct peers"
            )

        source_order = self._balance_sources(holders_by_chunk)
        download_id = (
            self._fault_handler.begin_download(file_id, holders_by_chunk)
            if self._fault_handler is not None
            else None
        )
        chunk_results: list[bytes | None] = [None] * chunk_count
        try:
            with ThreadPoolExecutor(max_workers=4, thread_name_prefix="dbp-chunk") as executor:
                futures: dict[Future[bytes], int] = {
                    executor.submit(
                        self._download_chunk,
                        manifest,
                        chunk_index,
                        source_order[chunk_index],
                        download_id,
                    ): chunk_index
                    for chunk_index in range(chunk_count)
                }
                for future in as_completed(futures):
                    chunk_index = futures[future]
                    chunk_results[chunk_index] = future.result()
                    if download_id is not None:
                        self._fault_handler.mark_complete(download_id, chunk_index)
        finally:
            if download_id is not None:
                self._fault_handler.finish_download(download_id)

        if any(chunk is None for chunk in chunk_results):
            raise DownloadError("Download ended with one or more incomplete chunks")

        ordered_chunks = [chunk for chunk in chunk_results if chunk is not None]
        data = self._chunker.reassemble_file(ordered_chunks)
        self._verify_file(data, manifest)
        return data

    def download_to(self, file_id: str, destination: str | Path) -> Path:
        """Download and verify a file, then write it to ``destination``."""
        data = self.download(file_id)
        target = Path(destination)
        target.write_bytes(data)
        return target

    def close(self) -> None:
        """Stop accepting responses for this downloader instance."""
        with self._pending_lock:
            self._closed = True
            for pending in self._pending.values():
                pending.error = DownloadError("Downloader closed during a transfer")
                pending.event.set()
            self._pending.clear()

    @staticmethod
    def _validate_manifest(file_id: str, manifest: FileManifest) -> None:
        requested_id = MultiSourceDownloader._decode_sha256(file_id, "requested file ID")
        manifest_id = MultiSourceDownloader._decode_sha256(manifest.file_id, "manifest file ID")
        file_digest = MultiSourceDownloader._decode_sha256(
            manifest.file_sha256, "whole-file hash"
        )
        chunk_digests = [
            MultiSourceDownloader._decode_sha256(value, "chunk hash")
            for value in manifest.chunk_hashes
        ]
        if requested_id != manifest_id or manifest_id != file_digest:
            raise DownloadError("Requested file ID, manifest ID, and file hash do not match")
        if (
            isinstance(manifest.size, bool)
            or not isinstance(manifest.size, int)
            or manifest.size < 0
            or manifest.chunk_size != CHUNK_SIZE
        ):
            raise DownloadError("Manifest size or chunk size is invalid")
        expected_count = (manifest.size + manifest.chunk_size - 1) // manifest.chunk_size
        if len(chunk_digests) != expected_count:
            raise DownloadError(
                f"Manifest has {len(chunk_digests)} chunk hashes; expected {expected_count}"
            )

    @staticmethod
    def _decode_sha256(value: str, label: str) -> bytes:
        if (
            not isinstance(value, str)
            or len(value) != 64
            or any(char not in "0123456789abcdef" for char in value)
        ):
            raise DownloadError(f"{label} must be 64 lowercase hexadecimal characters")
        return bytes.fromhex(value)

    @staticmethod
    def _unique_holders(holders: Sequence[ChunkSource]) -> tuple[ChunkSource, ...]:
        unique: dict[str, ChunkSource] = {}
        for source in holders:
            peer_id = MultiSourceDownloader._canonical_peer_id(source.peer_id)
            host, port = source.address
            if not host or not 1 <= port <= 65535:
                continue
            unique.setdefault(peer_id, source)
        return tuple(unique.values())

    @staticmethod
    def _canonical_peer_id(peer_id: str) -> str:
        return peer_id.rstrip("\x00").upper()

    @staticmethod
    def _balance_sources(
        holders_by_chunk: dict[int, tuple[ChunkSource, ...]],
    ) -> dict[int, tuple[ChunkSource, ...]]:
        """Order each chunk's sources to spread primary requests across peers."""
        usage: dict[str, int] = {}
        ordered: dict[int, tuple[ChunkSource, ...]] = {}
        for chunk_index, holders in holders_by_chunk.items():
            ranked = sorted(
                holders,
                key=lambda source: (
                    usage.get(MultiSourceDownloader._canonical_peer_id(source.peer_id), 0),
                    MultiSourceDownloader._canonical_peer_id(source.peer_id),
                ),
            )
            selected = ranked[0]
            selected_id = MultiSourceDownloader._canonical_peer_id(selected.peer_id)
            usage[selected_id] = usage.get(selected_id, 0) + 1
            ordered[chunk_index] = (selected, *[s for s in ranked if s is not selected])
        return ordered

    def _download_chunk(
        self,
        manifest: FileManifest,
        chunk_index: int,
        sources: Sequence[ChunkSource],
        download_id: str | None = None,
    ) -> bytes:
        chunk_digest = bytes.fromhex(manifest.chunk_hashes[chunk_index])
        chunk_length = min(
            manifest.chunk_size,
            manifest.size - chunk_index * manifest.chunk_size,
        )
        failures: list[str] = []
        attempted: set[str] = set()
        while True:
            if self._fault_handler is not None and download_id is not None:
                source = self._fault_handler.next_source(download_id, chunk_index)
                if source is None:
                    break
                sources = (source,)
            else:
                source = next(
                    (candidate for candidate in sources
                     if self._canonical_peer_id(candidate.peer_id) not in attempted),
                    None,
                )
                if source is None:
                    break
            attempted.add(self._canonical_peer_id(source.peer_id))
            transfer_id = uuid.uuid4().bytes
            pending = _PendingChunk(
                transfer_id=transfer_id,
                file_id=bytes.fromhex(manifest.file_id),
                chunk_index=chunk_index,
                chunk_digest=chunk_digest,
                chunk_length=chunk_length,
                source_peer_id=self._canonical_peer_id(source.peer_id),
                source_address=source.address,
            )
            with self._pending_lock:
                if self._closed:
                    raise DownloadError("Downloader is closed")
                self._pending[transfer_id] = pending

            def wake_on_departure() -> None:
                pending.error = DownloadError(
                    f"Source peer {source.peer_id} left during chunk {chunk_index}"
                )
                pending.event.set()

            if self._fault_handler is not None and download_id is not None:
                self._fault_handler.watch_assignment(
                    download_id, chunk_index, source.peer_id, wake_on_departure
                )

            try:
                attempt_timeout = (
                    self._fault_handler.request_timeout
                    if self._fault_handler is not None
                    else max(self._request_timeout, self._response_timeout)
                )
                deadline = time.monotonic() + attempt_timeout
                request = Packet.from_json(
                    MsgType.CHUNK_REQUEST,
                    seq_num=0,
                    sender_id=self._transport.sender_id,
                    obj={
                        "transfer_id": transfer_id.hex(),
                        "file_id": manifest.file_id.lower(),
                        "chunk_index": chunk_index,
                        "chunk_sha256": manifest.chunk_hashes[chunk_index].lower(),
                    },
                )
                seq_num = self._transport.send_reliable(request, source.address)
                remaining = max(0.0, deadline - time.monotonic())
                acknowledged = self._transport.wait_for_ack(
                    seq_num,
                    timeout=remaining,
                )
                if not acknowledged and not pending.event.is_set():
                    raise TimeoutError(f"No ACK for request from peer {source.peer_id}")
                if not pending.event.wait(timeout=max(0.0, deadline - time.monotonic())):
                    raise TimeoutError(f"No CHUNK_DATA response from peer {source.peer_id}")
                if pending.error is not None:
                    raise pending.error
                chunk = self._assemble_fragments(pending)
                actual_hash = hashlib.sha256(chunk).digest()
                if actual_hash != chunk_digest:
                    raise DownloadError(f"SHA-256 mismatch for chunk {chunk_index}")
                return chunk
            except (OSError, TimeoutError, ValueError, DownloadError) as exc:
                failures.append(f"{source.peer_id}: {exc}")
            finally:
                if self._fault_handler is not None and download_id is not None:
                    self._fault_handler.unwatch_assignment(
                        download_id, source.peer_id, wake_on_departure
                    )
                with self._pending_lock:
                    self._pending.pop(transfer_id, None)

        details = "; ".join(failures) or "no usable replica peers"
        raise ChunkDownloadError(
            f"Could not download chunk {chunk_index} of {manifest.file_id}: {details}"
        )

    def _handle_chunk_data(self, packet: Packet, address: Address) -> None:
        """Validate and collect one response fragment from a pending source."""
        if packet.msg_type != MsgType.CHUNK_DATA:
            return
        payload = packet.payload
        if len(payload) < _FRAGMENT_HEADER_SIZE:
            return
        try:
            (
                file_id,
                chunk_index,
                chunk_digest,
                total_length,
                transfer_id,
                fragment_index,
                fragment_count,
                fragment_offset,
                fragment_length,
            ) = _FRAGMENT_HEADER.unpack(payload[:_FRAGMENT_HEADER_SIZE])
        except struct.error:
            return

        with self._pending_lock:
            pending = self._pending.get(transfer_id)
            if pending is None or self._closed:
                return
            if (
                self._canonical_peer_id(packet.sender_id) != pending.source_peer_id
                or address != pending.source_address
            ):
                return
            try:
                fragment = payload[_FRAGMENT_HEADER_SIZE:]
                self._validate_fragment(
                    pending,
                    file_id=file_id,
                    chunk_index=chunk_index,
                    chunk_digest=chunk_digest,
                    total_length=total_length,
                    fragment_index=fragment_index,
                    fragment_count=fragment_count,
                    fragment_offset=fragment_offset,
                    fragment_length=fragment_length,
                    fragment=fragment,
                    datagram_size=HEADER_SIZE + len(payload),
                )
                previous = pending.fragments.get(fragment_index)
                current = (fragment_offset, fragment)
                if previous is not None and previous != current:
                    raise ValueError("Conflicting duplicate fragment")
                if pending.fragment_count is not None and pending.fragment_count != fragment_count:
                    raise ValueError("Inconsistent fragment count")
                pending.fragment_count = fragment_count
                pending.fragments[fragment_index] = current
                if len(pending.fragments) == fragment_count:
                    pending.event.set()
            except ValueError as exc:
                pending.error = exc
                pending.event.set()

    @staticmethod
    def _validate_fragment(
        pending: _PendingChunk,
        *,
        file_id: bytes,
        chunk_index: int,
        chunk_digest: bytes,
        total_length: int,
        fragment_index: int,
        fragment_count: int,
        fragment_offset: int,
        fragment_length: int,
        fragment: bytes,
        datagram_size: int,
    ) -> None:
        if datagram_size > min(MAX_UDP_PAYLOAD, MAX_UDP_DATAGRAM_SIZE):
            raise ValueError("CHUNK_DATA datagram exceeds the configured safe UDP limit")
        if file_id != pending.file_id or chunk_index != pending.chunk_index:
            raise ValueError("CHUNK_DATA file or chunk identity does not match request")
        if chunk_digest != pending.chunk_digest or total_length != pending.chunk_length:
            raise ValueError("CHUNK_DATA digest or chunk length does not match manifest")
        if not 1 <= fragment_count <= 0xFFFF or fragment_index >= fragment_count:
            raise ValueError("Invalid fragment index or count")
        if fragment_length == 0 or fragment_length != len(fragment):
            raise ValueError("Fragment length does not match payload bytes")
        if fragment_length > _MAX_FRAGMENT_DATA:
            raise ValueError("Fragment data exceeds the configured safe UDP limit")
        if fragment_offset + fragment_length > total_length:
            raise ValueError("Fragment exceeds the complete chunk bounds")

    @staticmethod
    def _assemble_fragments(pending: _PendingChunk) -> bytes:
        if pending.fragment_count is None or len(pending.fragments) != pending.fragment_count:
            raise DownloadError("Chunk response is missing one or more fragments")
        by_offset = sorted(pending.fragments.values(), key=lambda item: item[0])
        expected_offset = 0
        parts: list[bytes] = []
        for offset, fragment in by_offset:
            if offset != expected_offset:
                raise DownloadError("Chunk fragments contain a gap or overlap")
            parts.append(fragment)
            expected_offset += len(fragment)
        if expected_offset != pending.chunk_length:
            raise DownloadError("Reassembled chunk length does not match manifest")
        return b"".join(parts)

    @staticmethod
    def _verify_file(data: bytes, manifest: FileManifest) -> None:
        if len(data) != manifest.size:
            raise DownloadError(
                f"Reassembled file has {len(data)} bytes; expected {manifest.size}"
            )
        expected_digest = bytes.fromhex(manifest.file_sha256)
        if hashlib.sha256(data).digest() != expected_digest:
            raise DownloadError("Whole-file SHA-256 does not match the manifest")
