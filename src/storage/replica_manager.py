"""Round-robin chunk placement over reliable DBP v1 UDP peers."""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import math
import os
import struct
import threading
import time
from pathlib import Path
from typing import Callable, MutableMapping, Protocol, Sequence
import uuid

from src.membership.peer_table import PeerInfo, PeerTable
from src.protocol.constants import (
    ACK_TIMEOUT,
    CHUNK_SIZE,
    HEADER_SIZE,
    MAX_RETRIES,
    MAX_UDP_DATAGRAM_SIZE,
    MAX_UDP_PAYLOAD,
    REPLICATION_FACTOR,
    MsgType,
)
from src.protocol.packet import Packet
from src.storage.chunker import ChunkData, FileChunker
from src.storage.manifest import FileManifest, ManifestRegistry

Address = tuple[str, int]
_FRAGMENT_HEADER = struct.Struct("!32sI32sI16sHHII")
_FRAGMENT_HEADER_SIZE = _FRAGMENT_HEADER.size
_MAX_FRAGMENT_DATA = min(MAX_UDP_PAYLOAD, MAX_UDP_DATAGRAM_SIZE) - HEADER_SIZE - _FRAGMENT_HEADER_SIZE
_MAX_PENDING_TRANSFERS = 512
_ASSEMBLY_TTL_SECONDS = 60.0
_FRAGMENT_WINDOW = 8


class ReliableTransport(Protocol):
    """Reliable UDP interface required by the replica manager."""

    sender_id: str

    def register_handler(
        self, msg_type: MsgType | None, handler: Callable[[Packet, Address], None]
    ) -> None: ...

    def send_reliable(self, packet: Packet, addr: Address) -> int: ...

    def wait_for_ack(self, seq_num: int, timeout: float | None = None) -> bool: ...


@dataclass
class _FragmentAssembly:
    """Fragments received for one source and transfer identifier."""

    file_id: bytes
    chunk_index: int
    chunk_digest: bytes
    total_length: int
    fragment_count: int
    created_at: float = field(default_factory=time.monotonic)
    fragments: dict[int, tuple[int, bytes]] = field(default_factory=dict)


class ReplicaPlacementError(RuntimeError):
    """Raised when a file cannot be placed at its required replica count."""

    def __init__(self, message: str, peer_ids: Sequence[str] = ()) -> None:
        super().__init__(message)
        self.peer_ids = tuple(peer_ids)


class ReplicaManager:
    """Stripe verified file chunks and track their peer replicas.

    ``chunk_store`` is an optional local persistence adapter keyed by
    ``(file_id, chunk_index)``. The default is an in-memory store. Incoming
    chunks are added to the manifest registry only after complete reassembly
    and SHA-256 verification.
    """

    def __init__(
        self,
        transport: ReliableTransport,
        peer_table: PeerTable,
        manifest_registry: ManifestRegistry,
        *,
        replication_factor: int = REPLICATION_FACTOR,
        chunk_store: MutableMapping[tuple[str, int], bytes] | None = None,
        ack_timeout: float | None = None,
    ) -> None:
        if (
            isinstance(replication_factor, bool)
            or not isinstance(replication_factor, int)
            or replication_factor < REPLICATION_FACTOR
        ):
            raise ValueError(f"replication_factor must be at least {REPLICATION_FACTOR}")
        if ack_timeout is not None and ack_timeout <= 0:
            raise ValueError("ack_timeout must be positive")
        self._transport = transport
        self._peer_table = peer_table
        self._registry = manifest_registry
        self._replication_factor = replication_factor
        self._ack_timeout = ack_timeout
        self.chunk_store: MutableMapping[tuple[str, int], bytes] = (
            chunk_store if chunk_store is not None else {}
        )
        self._lock = threading.RLock()
        self._assemblies: dict[tuple[str, bytes, bytes, int], _FragmentAssembly] = {}
        self._verified_unannounced: dict[tuple[str, int], bytes] = {}
        self._replicating_files: set[str] = set()
        self._transport.register_handler(MsgType.CHUNK_STORE, self._handle_chunk_store)
        self._transport.register_handler(MsgType.FILE_ANNOUNCE, self._handle_file_announce)

    def plan_placement(
        self,
        total_chunks: int,
        *,
        _excluded_peers: frozenset[str] = frozenset(),
    ) -> dict[int, tuple[str, ...]]:
        """Return a balanced, deterministic assignment for each chunk."""
        if isinstance(total_chunks, bool) or not isinstance(total_chunks, int) or total_chunks < 0:
            raise ValueError("total_chunks must be a non-negative integer")
        if total_chunks == 0:
            return {}
        local_id = self._canonical_peer_id(self._transport.sender_id)
        peer_ids = {local_id}
        peer_ids.update(
            canonical
            for peer in self._peer_table.get_active_peers(exclude_peer_id=self._transport.sender_id)
            if (canonical := self._canonical_peer_id(peer.peer_id)) not in _excluded_peers
        )
        ordered_ids = sorted(peer_ids)
        if len(ordered_ids) < 2:
            raise ReplicaPlacementError(
                f"Sharing needs at least two distinct active peers; found {len(ordered_ids)}"
            )
        # With exactly two peers, keep one balanced copy of each chunk. This
        # degraded mode lets peers share and download while both are online;
        # normal two-copy fault tolerance resumes automatically at 3+ peers.
        target_replicas = min(self._replication_factor, len(ordered_ids) - 1)
        loads = {peer_id: 0 for peer_id in ordered_ids}
        peer_ranks = {peer_id: rank for rank, peer_id in enumerate(ordered_ids)}
        assignments: dict[int, tuple[str, ...]] = {}
        for chunk_index in range(total_chunks):
            candidates = sorted(
                ordered_ids,
                key=lambda peer_id: (
                    loads[peer_id],
                    (peer_ranks[peer_id] - chunk_index) % len(ordered_ids),
                ),
            )
            selected = candidates[:target_replicas]
            if len(selected) < target_replicas:
                raise ReplicaPlacementError("Unable to find a valid replica placement")
            assignments[chunk_index] = tuple(selected)
            for peer_id in selected:
                loads[peer_id] += 1
        return assignments

    def replicate_file(
        self,
        manifest: FileManifest,
        chunks: Sequence[bytes | ChunkData],
        *,
        progress_callback: Callable[[int, int, str], None] | None = None,
        _excluded_peers: frozenset[str] = frozenset(),
    ) -> dict[int, tuple[str, ...]]:
        """Store chunks, report byte progress, and announce the completed manifest."""
        normalized = self._validate_file_chunks(manifest, chunks)
        added_guard = False
        with self._lock:
            if manifest.file_id not in self._replicating_files:
                self._replicating_files.add(manifest.file_id)
                added_guard = True
        try:
            return self._replicate_file_locked_guard(
                manifest,
                normalized,
                progress_callback=progress_callback,
                _excluded_peers=_excluded_peers,
            )
        finally:
            if added_guard:
                with self._lock:
                    self._replicating_files.discard(manifest.file_id)

    def _replicate_file_locked_guard(
        self,
        manifest: FileManifest,
        normalized: list[bytes],
        *,
        progress_callback: Callable[[int, int, str], None] | None = None,
        _excluded_peers: frozenset[str] = frozenset(),
    ) -> dict[int, tuple[str, ...]]:
        # Preserve any earlier successful sharing of the same content. A failed
        # retry should only remove state created by this invocation.
        preexisting = self._registry.get_manifest(manifest.file_id) is not None
        assignments = self.plan_placement(len(normalized), _excluded_peers=_excluded_peers)
        self._registry.register_manifest(manifest)
        local_id = self._canonical_peer_id(self._transport.sender_id)
        peers_by_id = {
            canonical: peer
            for peer in self._peer_table.get_active_peers(exclude_peer_id=self._transport.sender_id)
            if (canonical := self._canonical_peer_id(peer.peer_id)) not in _excluded_peers
        }

        completed_bytes = 0
        if progress_callback is not None:
            progress_callback(0, manifest.file_size, "uploading")
        for chunk_index, data in enumerate(normalized):
            for peer_id in assignments[chunk_index]:
                if peer_id == local_id:
                    self.chunk_store[(manifest.file_id, chunk_index)] = data
                else:
                    peer = peers_by_id.get(peer_id)
                    if peer is None:
                        failed_peer_id = peer_id
                    else:
                        try:
                            self._send_chunk(manifest, chunk_index, data, peer_id, peer.address)
                        except (OSError, RuntimeError, ReplicaPlacementError):
                            failed_peer_id = peer.peer_id
                        else:
                            failed_peer_id = None
                    if failed_peer_id is not None:
                        next_excluded = _excluded_peers | {self._canonical_peer_id(failed_peer_id)}
                        self._peer_table.remove_peer(failed_peer_id)
                        self._registry.remove_peer_from_all(failed_peer_id)
                        for previous_index in range(len(normalized)):
                            self.chunk_store.pop((manifest.file_id, previous_index), None)
                        if not preexisting:
                            self._registry.remove_manifest(manifest.file_id)
                        if progress_callback is not None:
                            progress_callback(0, manifest.file_size, "retrying")
                        try:
                            return self.replicate_file(
                                manifest,
                                normalized,
                                progress_callback=progress_callback,
                                _excluded_peers=next_excluded,
                            )
                        except Exception:
                            if not preexisting:
                                self._registry.remove_manifest(manifest.file_id)
                            raise
                self._registry.add_chunk_holder(manifest.file_id, chunk_index, peer_id)
            completed_bytes += len(data)
            if progress_callback is not None:
                progress_callback(completed_bytes, manifest.file_size, "uploading")

        required_replicas = len(next(iter(assignments.values()), ()))
        under_replicated = any(
            len(self._registry.get_chunk_holders(manifest.file_id, chunk_index))
            < required_replicas
            for chunk_index in range(manifest.total_chunks)
        )
        if under_replicated:
            for chunk_index in range(len(normalized)):
                self.chunk_store.pop((manifest.file_id, chunk_index), None)
            if not preexisting:
                self._registry.remove_manifest(manifest.file_id)
            raise ReplicaPlacementError("Manifest still has chunks below the replica target")
        announced = self._registry.get_manifest(manifest.file_id)
        try:
            self._broadcast_manifest(announced or manifest)
        except ReplicaPlacementError as exc:
            failed_ids = {self._canonical_peer_id(peer_id) for peer_id in exc.peer_ids}
            if not failed_ids:
                raise
            next_excluded = _excluded_peers | failed_ids
            for peer in self._peer_table.get_active_peers(
                exclude_peer_id=self._transport.sender_id
            ):
                if self._canonical_peer_id(peer.peer_id) in failed_ids:
                    self._peer_table.remove_peer(peer.peer_id)
            for peer_id in exc.peer_ids:
                self._registry.remove_peer_from_all(peer_id)
            for chunk_index in range(len(normalized)):
                self.chunk_store.pop((manifest.file_id, chunk_index), None)
            if not preexisting:
                self._registry.remove_manifest(manifest.file_id)
            if progress_callback is not None:
                progress_callback(0, manifest.file_size, "retrying")
            try:
                return self.replicate_file(
                    manifest,
                    normalized,
                    progress_callback=progress_callback,
                    _excluded_peers=next_excluded,
                )
            except Exception:
                if not preexisting:
                    self._registry.remove_manifest(manifest.file_id)
                raise
        if progress_callback is not None:
            progress_callback(manifest.file_size, manifest.file_size, "completed")
        return assignments

    def get_chunk(self, file_id: str, chunk_index: int) -> bytes | None:
        """Return a locally stored chunk, if present."""
        with self._lock:
            return self.chunk_store.get((file_id, chunk_index))

    def seed_default_shared_files(
        self,
        shared_dir: str | os.PathLike[str] | None = None,
        peer_id: str | None = None,
        count: int = 2,
        size_mb: float = 2.2,
    ) -> list[FileManifest]:
        """Load or create deterministic sample files, then replicate them.

        Existing regular files at least ``size_mb`` MiB are reused first. New
        files are created exclusively, so an existing file is never replaced.
        Call after at least ``REPLICATION_FACTOR`` active peers are available.

        ``shared_dir`` defaults to ``~/.digital_baithak/shared/<peer_id>``.
        For convenience, a bare eight-character first argument is treated as
        ``peer_id``, so ``seed_default_shared_files(peer_id)`` also works.
        """
        if (
            isinstance(shared_dir, str)
            and peer_id is None
            and len(shared_dir) == 8
            and shared_dir.isalnum()
            and not Path(shared_dir).exists()
        ):
            peer_id, shared_dir = shared_dir, None

        if isinstance(count, bool) or not isinstance(count, int) or count < 2:
            raise ValueError("count must be an integer of at least 2")
        if (
            isinstance(size_mb, bool)
            or not isinstance(size_mb, (int, float))
            or not math.isfinite(float(size_mb))
            or size_mb < 2
        ):
            raise ValueError("size_mb must be a finite number of at least 2")

        requested_peer_id = peer_id if peer_id is not None else self._transport.sender_id
        if not isinstance(requested_peer_id, str) or not requested_peer_id:
            raise ValueError("peer_id must be a non-empty string")
        resolved_peer_id = self._canonical_peer_id(requested_peer_id)
        minimum_size = math.ceil(float(size_mb) * 1024 * 1024)
        directory = (
            Path(shared_dir).expanduser()
            if shared_dir is not None
            else Path.home() / ".digital_baithak" / "shared" / resolved_peer_id
        )
        directory.mkdir(parents=True, exist_ok=True)

        selected_files = sorted(
            (
                path
                for path in directory.iterdir()
                if not path.is_symlink()
                and path.is_file()
                and path.stat().st_size >= minimum_size
            ),
            key=lambda path: path.name.casefold(),
        )[:count]
        safe_peer_id = "".join(
            char for char in resolved_peer_id if char.isalnum() or char in "-_"
        ) or "peer"
        sample_index = 0
        while len(selected_files) < count:
            candidate = directory / f"sample_{safe_peer_id}_{sample_index + 1:02d}.bin"
            suffix = 1
            while candidate.exists():
                candidate = directory / (
                    f"sample_{safe_peer_id}_{sample_index + 1:02d}_{suffix}.bin"
                )
                suffix += 1
            seed = f"digital-baithak-seed-v1:{resolved_peer_id}:{sample_index}".encode()
            contents = hashlib.shake_256(seed).digest(minimum_size)
            try:
                with candidate.open("xb") as sample_file:
                    sample_file.write(contents)
            except FileExistsError:
                continue
            selected_files.append(candidate)
            sample_index += 1

        manifests: list[FileManifest] = []
        for path in selected_files:
            file_sha256, chunks = FileChunker.split_file(str(path))
            current = self._registry.get_manifest(file_sha256)
            manifest = FileManifest(
                file_id=file_sha256,
                filename=current.filename if current is not None else path.name,
                file_size=path.stat().st_size,
                file_sha256=file_sha256,
                total_chunks=len(chunks),
                chunk_hashes=[chunk.sha256 for chunk in chunks],
            )
            local_id = self._canonical_peer_id(self._transport.sender_id)
            already_replicated = current is not None and all(
                len(self._registry.get_chunk_holders(file_sha256, index))
                >= self._replication_factor
                for index in range(manifest.total_chunks)
            ) and any(
                local_id in self._registry.get_chunk_holders(file_sha256, index)
                for index in range(manifest.total_chunks)
            )
            if already_replicated:
                manifests.append(current)
            else:
                self.replicate_file(manifest, chunks)
                manifests.append(self._registry.get_manifest(file_sha256) or manifest)
        return manifests

    def on_peer_joined(self, peer_info: PeerInfo) -> dict[str, tuple[int, ...]]:
        """Synchronize manifests and a balanced chunk subset after discovery."""
        peer_id = getattr(peer_info, "peer_id", None)
        if not isinstance(peer_id, str) or not peer_id:
            raise ValueError("peer_info must expose a non-empty peer_id")
        return self.sync_peer(peer_id)

    def sync_peer(self, peer_id: str) -> dict[str, tuple[int, ...]]:
        """Send manifests and rebalance a share of local chunks to a new peer.

        Register this method as ``PeerDiscovery(on_peer_joined=manager.on_peer_joined)``.
        Repeated calls are safe: chunks already listed for the joining peer are skipped.
        """
        peer = self._peer_table.get_peer(peer_id)
        if peer is None or peer.status != "ACTIVE":
            raise ReplicaPlacementError(f"Peer {peer_id} is not active")
        target_id = self._canonical_peer_id(peer_id)
        manifest_entries = json.loads(self._registry.to_json()).get("manifests", [])
        with self._lock:
            active_uploads = set(self._replicating_files)
        manifests = [
            FileManifest.from_dict(entry)
            for entry in manifest_entries
            if entry.get("file_id") not in active_uploads
        ]
        if not manifests:
            return {}

        # Send metadata first so the receiver can validate and register each chunk.
        for manifest in manifests:
            self._send_manifest(manifest, peer.address)

        active_ids = {
            self._canonical_peer_id(active.peer_id)
            for active in self._peer_table.get_active_peers()
        }
        active_ids.add(self._canonical_peer_id(self._transport.sender_id))
        peer_count_after_join = max(1, len(active_ids))
        transferred: dict[str, tuple[int, ...]] = {}

        for manifest in manifests:
            holders_by_chunk = {
                index: set(manifest.chunk_locations.get(index, set()))
                for index in range(manifest.total_chunks)
            }
            already_held = {
                index for index, holders in holders_by_chunk.items() if target_id in holders
            }
            total_replicas = sum(len(holders) for holders in holders_by_chunk.values())
            desired = (total_replicas + peer_count_after_join - 1) // peer_count_after_join
            remaining = max(0, desired - len(already_held))
            local_id = self._canonical_peer_id(self._transport.sender_id)
            candidates = [
                index
                for index in range(manifest.total_chunks)
                if index not in already_held
                and (manifest.file_id, index) in self.chunk_store
                and local_id in holders_by_chunk[index]
            ]
            candidates.sort(key=lambda index: (len(holders_by_chunk[index]), index))
            selected = candidates[:remaining]
            for chunk_index in selected:
                data = self.chunk_store[(manifest.file_id, chunk_index)]
                self._send_chunk(manifest, chunk_index, data, peer_id, peer.address)
                self._registry.add_chunk_holder(manifest.file_id, chunk_index, target_id)
            transferred[manifest.file_id] = tuple(selected)

        # Propagate updated holder maps so all known peers share the new registry.
        for manifest in manifests:
            updated = self._registry.get_manifest(manifest.file_id)
            if updated is not None:
                self._broadcast_manifest(updated)
        return transferred

    def _send_chunk(
        self,
        manifest: FileManifest,
        chunk_index: int,
        data: bytes,
        peer_id: str,
        address: Address,
    ) -> None:
        transfer_id = uuid.uuid4().bytes
        chunk_digest = bytes.fromhex(manifest.chunk_hashes[chunk_index])
        fragment_count = (len(data) + _MAX_FRAGMENT_DATA - 1) // _MAX_FRAGMENT_DATA
        if not 1 <= fragment_count <= 0xFFFF:
            raise ReplicaPlacementError("Chunk requires an unsupported fragment count")
        for batch_start in range(0, fragment_count, _FRAGMENT_WINDOW):
            pending: list[tuple[int, int]] = []
            for fragment_index in range(
                batch_start, min(batch_start + _FRAGMENT_WINDOW, fragment_count)
            ):
                offset = fragment_index * _MAX_FRAGMENT_DATA
                fragment = data[offset : offset + _MAX_FRAGMENT_DATA]
                envelope = _FRAGMENT_HEADER.pack(
                    bytes.fromhex(manifest.file_id),
                    chunk_index,
                    chunk_digest,
                    len(data),
                    transfer_id,
                    fragment_index,
                    fragment_count,
                    offset,
                    len(fragment),
                )
                packet = Packet(
                    msg_type=MsgType.CHUNK_STORE,
                    seq_num=0,
                    sender_id=self._transport.sender_id,
                    payload=envelope + fragment,
                )
                seq_num = self._transport.send_reliable(packet, address)
                pending.append((fragment_index, seq_num))
            budget = (
                self._ack_timeout
                if self._ack_timeout is not None
                else ACK_TIMEOUT * (MAX_RETRIES + 1) + 0.5
            )
            deadline = time.monotonic() + budget
            for fragment_index, seq_num in pending:
                wait_timeout = (
                    self._ack_timeout
                    if self._ack_timeout is not None
                    else max(0.05, deadline - time.monotonic())
                )
                if not self._transport.wait_for_ack(seq_num, timeout=wait_timeout):
                    raise ReplicaPlacementError(
                        f"No reliable ACK storing chunk {chunk_index}, fragment "
                        f"{fragment_index + 1}/{fragment_count}, on peer {peer_id}"
                    )

    def _broadcast_manifest(self, manifest: FileManifest) -> tuple[str, ...]:
        payload = self._manifest_payload(manifest)
        required_holders = {
            self._canonical_peer_id(peer_id)
            for peer_ids in manifest.chunk_locations.values()
            for peer_id in peer_ids
            if self._canonical_peer_id(peer_id)
            != self._canonical_peer_id(self._transport.sender_id)
        }
        failed_optional: list[str] = []
        failed_holders: list[str] = []
        for peer in self._peer_table.get_active_peers(exclude_peer_id=self._transport.sender_id):
            peer_id = self._canonical_peer_id(peer.peer_id)
            try:
                self._send_manifest_payload(
                    payload,
                    peer.address,
                    peer.peer_id,
                    wait_for_ack=peer_id in required_holders,
                )
            except (OSError, RuntimeError, ReplicaPlacementError):
                if peer_id in required_holders:
                    failed_holders.append(peer.peer_id)
                else:
                    failed_optional.append(peer.peer_id)
        if failed_holders:
            raise ReplicaPlacementError(
                "Could not announce file metadata to replica peer(s): "
                + ", ".join(failed_holders),
                peer_ids=failed_holders,
            )
        return tuple(failed_optional)

    @staticmethod
    def _manifest_payload(manifest: FileManifest) -> dict[str, object]:
        """Build FILE_ANNOUNCE fields, including replica locations for join sync."""
        return {
            "file_id": manifest.file_id,
            "name": manifest.filename,
            "size": manifest.file_size,
            "chunk_size": CHUNK_SIZE,
            "chunk_count": manifest.total_chunks,
            "file_sha256": manifest.file_sha256,
            "chunk_sha256": list(manifest.chunk_hashes),
            "chunk_locations": {
                str(index): sorted(peer_ids)
                for index, peer_ids in sorted(manifest.chunk_locations.items())
            },
        }

    def _send_manifest(self, manifest: FileManifest, address: Address) -> None:
        self._send_manifest_payload(
            self._manifest_payload(manifest), address, "joining peer"
        )

    def _send_manifest_payload(
        self,
        payload: dict[str, object],
        address: Address,
        peer_id: str,
        *,
        wait_for_ack: bool = True,
    ) -> None:
        packet = Packet.from_json(
            MsgType.FILE_ANNOUNCE,
            seq_num=0,
            sender_id=self._transport.sender_id,
            obj=payload,
        )
        seq_num = self._transport.send_reliable(packet, address)
        if not wait_for_ack:
            return
        if not self._transport.wait_for_ack(seq_num, timeout=self._ack_timeout):
            raise ReplicaPlacementError(f"No reliable FILE_ANNOUNCE ACK from peer {peer_id}")

    def _handle_chunk_store(self, packet: Packet, address: Address) -> None:
        """Collect a fragment; store and advertise only a fully verified chunk."""
        del address
        if packet.msg_type != MsgType.CHUNK_STORE or len(packet.payload) <= _FRAGMENT_HEADER_SIZE:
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
            ) = _FRAGMENT_HEADER.unpack(packet.payload[:_FRAGMENT_HEADER_SIZE])
        except struct.error:
            return
        fragment = packet.payload[_FRAGMENT_HEADER_SIZE:]
        if (
            HEADER_SIZE + len(packet.payload) > MAX_UDP_PAYLOAD
            or not 1 <= total_length <= CHUNK_SIZE
            or not 1 <= fragment_count <= 0xFFFF
            or fragment_index >= fragment_count
            or fragment_length != len(fragment)
            or fragment_length > _MAX_FRAGMENT_DATA
            or fragment_offset + fragment_length > total_length
        ):
            return
        source_id = self._canonical_peer_id(packet.sender_id)
        key = (source_id, transfer_id, file_id, chunk_index)
        with self._lock:
            self._expire_assemblies()
            assembly = self._assemblies.get(key)
            if assembly is None:
                if len(self._assemblies) >= _MAX_PENDING_TRANSFERS:
                    return
                assembly = _FragmentAssembly(
                    file_id=file_id,
                    chunk_index=chunk_index,
                    chunk_digest=chunk_digest,
                    total_length=total_length,
                    fragment_count=fragment_count,
                )
                self._assemblies[key] = assembly
            elif (
                assembly.chunk_digest != chunk_digest
                or assembly.total_length != total_length
                or assembly.fragment_count != fragment_count
            ):
                self._assemblies.pop(key, None)
                return

            previous = assembly.fragments.get(fragment_index)
            current = (fragment_offset, fragment)
            if previous is not None and previous != current:
                self._assemblies.pop(key, None)
                return
            assembly.fragments[fragment_index] = current
            if len(assembly.fragments) != assembly.fragment_count:
                return
            parts = sorted(assembly.fragments.values(), key=lambda item: item[0])
            expected_offset = 0
            for offset, part in parts:
                if offset != expected_offset:
                    self._assemblies.pop(key, None)
                    return
                expected_offset += len(part)
            if expected_offset != assembly.total_length:
                self._assemblies.pop(key, None)
                return
            data = b"".join(part for _, part in parts)
            self._assemblies.pop(key, None)
            if hashlib.sha256(data).digest() != assembly.chunk_digest:
                return
            file_id_hex = file_id.hex()
            manifest = self._registry.get_manifest(file_id_hex)
            if manifest is not None:
                if (
                    not 0 <= chunk_index < manifest.total_chunks
                    or manifest.chunk_hashes[chunk_index] != assembly.chunk_digest.hex()
                    or len(data) != min(CHUNK_SIZE, manifest.file_size - chunk_index * CHUNK_SIZE)
                ):
                    return
            key = (file_id_hex, chunk_index)
            if manifest is None:
                if len(self._verified_unannounced) >= _MAX_PENDING_TRANSFERS and key not in self._verified_unannounced:
                    return
            self.chunk_store[key] = data
            if manifest is None:
                self._verified_unannounced[key] = assembly.chunk_digest
            else:
                self._registry.add_chunk_holder(
                    file_id_hex,
                    chunk_index,
                    self._canonical_peer_id(self._transport.sender_id),
                )

    def _handle_file_announce(self, packet: Packet, address: Address) -> None:
        """Validate an announced manifest and reconcile previously verified chunks."""
        del address
        if packet.msg_type != MsgType.FILE_ANNOUNCE:
            return
        try:
            value = packet.json_payload()
            manifest = FileManifest.from_dict(
                {
                    "file_id": value["file_id"],
                    "filename": value["name"],
                    "size": value["size"],
                    "chunk_size": value["chunk_size"],
                    "chunk_count": value["chunk_count"],
                    "file_sha256": value["file_sha256"],
                    "chunk_sha256": value["chunk_sha256"],
                    "chunk_locations": value.get("chunk_locations", {}),
                }
            )
            if manifest.file_id != manifest.file_sha256:
                return
            self._registry.register_manifest(manifest)
            with self._lock:
                for key, digest in list(self._verified_unannounced.items()):
                    file_id, chunk_index = key
                    if file_id != manifest.file_id:
                        continue
                    if (
                        0 <= chunk_index < manifest.total_chunks
                        and manifest.chunk_hashes[chunk_index] == digest.hex()
                        and (file_id, chunk_index) in self.chunk_store
                        and len(self.chunk_store[(file_id, chunk_index)])
                        == min(CHUNK_SIZE, manifest.file_size - chunk_index * CHUNK_SIZE)
                    ):
                        self._registry.add_chunk_holder(
                            manifest.file_id,
                            chunk_index,
                            self._canonical_peer_id(self._transport.sender_id),
                        )
                    self._verified_unannounced.pop(key, None)
        except (KeyError, TypeError, ValueError):
            return

    def _expire_assemblies(self) -> None:
        cutoff = time.monotonic() - _ASSEMBLY_TTL_SECONDS
        for key, assembly in list(self._assemblies.items()):
            if assembly.created_at < cutoff:
                self._assemblies.pop(key, None)

    @staticmethod
    def _validate_file_chunks(
        manifest: FileManifest,
        chunks: Sequence[bytes | ChunkData],
    ) -> list[bytes]:
        if not isinstance(manifest, FileManifest):
            raise ValueError("manifest must be a FileManifest")
        if len(chunks) != manifest.total_chunks:
            raise ValueError("chunk count does not match manifest")
        normalized: list[bytes] = []
        for index, item in enumerate(chunks):
            if isinstance(item, ChunkData):
                if item.index != index:
                    raise ValueError("ChunkData indexes must be in manifest order")
                data = item.data
            else:
                data = item
            if not isinstance(data, bytes):
                raise ValueError("chunks must contain bytes or ChunkData values")
            expected_length = min(CHUNK_SIZE, manifest.file_size - index * CHUNK_SIZE)
            if len(data) != expected_length:
                raise ValueError(f"chunk {index} has an invalid length")
            if hashlib.sha256(data).hexdigest() != manifest.chunk_hashes[index]:
                raise ValueError(f"chunk {index} SHA-256 does not match manifest")
            normalized.append(data)
        if sum(map(len, normalized)) != manifest.file_size:
            raise ValueError("chunk lengths do not match manifest file_size")
        return normalized

    @staticmethod
    def _canonical_peer_id(peer_id: str) -> str:
        return peer_id.rstrip("\x00").upper()
