"""Validated file metadata and thread-safe replica-location registry."""

from dataclasses import dataclass, field
import hashlib
import json
import threading
from typing import Any

from src.protocol.constants import CHUNK_SIZE, REPLICATION_FACTOR


@dataclass
class FileManifest:
    """Immutable file identity and chunk hashes, plus known replica holders."""

    file_id: str
    filename: str
    file_size: int
    file_sha256: str
    total_chunks: int
    chunk_hashes: list[str]
    chunk_locations: dict[int, set[str]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.file_id = self._validate_digest(self.file_id, "file_id")
        self.file_sha256 = self._validate_digest(self.file_sha256, "file_sha256")
        if self.file_id != self.file_sha256:
            raise ValueError("file_id must equal file_sha256")
        if not isinstance(self.filename, str) or not self.filename:
            raise ValueError("filename must be a non-empty string")
        if isinstance(self.file_size, bool) or not isinstance(self.file_size, int):
            raise ValueError("file_size must be a non-negative integer")
        if self.file_size < 0:
            raise ValueError("file_size must be a non-negative integer")
        if isinstance(self.total_chunks, bool) or not isinstance(self.total_chunks, int):
            raise ValueError("total_chunks must be a non-negative integer")
        if self.total_chunks < 0:
            raise ValueError("total_chunks must be a non-negative integer")

        expected_count = (
            (self.file_size + CHUNK_SIZE - 1) // CHUNK_SIZE if self.file_size else 0
        )
        if self.total_chunks != expected_count:
            raise ValueError(
                f"total_chunks is {self.total_chunks}; expected {expected_count} for file_size"
            )
        if not isinstance(self.chunk_hashes, list):
            raise ValueError("chunk_hashes must be a list")
        if len(self.chunk_hashes) != self.total_chunks:
            raise ValueError("chunk_hashes length must equal total_chunks")
        self.chunk_hashes = [
            self._validate_digest(digest, f"chunk_hashes[{index}]")
            for index, digest in enumerate(self.chunk_hashes)
        ]
        self.chunk_locations = self._copy_locations(self.chunk_locations)

    @property
    def size(self) -> int:
        """Alias required by the transfer downloader interface."""
        return self.file_size

    @property
    def chunk_size(self) -> int:
        """Canonical fixed DBP storage chunk size."""
        return CHUNK_SIZE

    def copy(self) -> "FileManifest":
        """Return a separate manifest with copied hash and holder collections."""
        return FileManifest(
            file_id=self.file_id,
            filename=self.filename,
            file_size=self.file_size,
            file_sha256=self.file_sha256,
            total_chunks=self.total_chunks,
            chunk_hashes=list(self.chunk_hashes),
            chunk_locations={
                chunk_index: set(peer_ids)
                for chunk_index, peer_ids in self.chunk_locations.items()
            },
        )

    def to_dict(self) -> dict[str, Any]:
        """Return DBP manifest fields and local replica locations as JSON data."""
        return {
            "file_id": self.file_id,
            "filename": self.filename,
            "size": self.file_size,
            "file_sha256": self.file_sha256,
            "chunk_size": CHUNK_SIZE,
            "chunk_count": self.total_chunks,
            "chunk_sha256": list(self.chunk_hashes),
            "chunk_locations": {
                str(index): sorted(peer_ids)
                for index, peer_ids in sorted(self.chunk_locations.items())
            },
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "FileManifest":
        """Build and validate a manifest from the DBP JSON field names."""
        if not isinstance(value, dict):
            raise ValueError("manifest JSON must be an object")
        if value.get("chunk_size", CHUNK_SIZE) != CHUNK_SIZE:
            raise ValueError(f"chunk_size must equal CHUNK_SIZE ({CHUNK_SIZE})")
        return cls(
            file_id=value.get("file_id"),
            filename=value.get("filename"),
            file_size=value.get("size"),
            file_sha256=value.get("file_sha256"),
            total_chunks=value.get("chunk_count"),
            chunk_hashes=value.get("chunk_sha256"),
            chunk_locations=value.get("chunk_locations", {}),
        )

    @staticmethod
    def _validate_digest(value: str, label: str) -> str:
        if (
            not isinstance(value, str)
            or len(value) != hashlib.sha256().digest_size * 2
            or any(char not in "0123456789abcdef" for char in value)
        ):
            raise ValueError(f"{label} must be 64 lowercase hexadecimal characters")
        return value

    def _copy_locations(self, locations: dict[int, set[str]]) -> dict[int, set[str]]:
        if not isinstance(locations, dict):
            raise ValueError("chunk_locations must be a dictionary")
        copied: dict[int, set[str]] = {}
        for index, peer_ids in locations.items():
            if isinstance(index, bool):
                raise ValueError("chunk location indexes must be integers")
            if not isinstance(index, int):
                try:
                    index = int(index)
                except (TypeError, ValueError) as exc:
                    raise ValueError("chunk location indexes must be integers") from exc
            if not 0 <= index < self.total_chunks:
                raise ValueError(f"chunk location index out of range: {index}")
            if not isinstance(peer_ids, (set, list, tuple)):
                raise ValueError("chunk location peer IDs must be a collection")
            normalized = set(peer_ids)
            if any(not isinstance(peer_id, str) or not peer_id for peer_id in normalized):
                raise ValueError("peer IDs must be non-empty strings")
            copied[index] = normalized
        return copied


class ManifestRegistry:
    """Thread-safe manifest store and per-chunk replica-location index."""

    def __init__(self) -> None:
        self._manifests: dict[str, FileManifest] = {}
        self._lock = threading.RLock()

    def register_manifest(self, manifest: FileManifest) -> None:
        """Register a manifest; identical announcements are safe to repeat."""
        if not isinstance(manifest, FileManifest):
            raise ValueError("manifest must be a FileManifest")
        incoming = manifest.copy()
        with self._lock:
            existing = self._manifests.get(incoming.file_id)
            if existing is None:
                self._manifests[incoming.file_id] = incoming
                return
            if self._content_key(existing) != self._content_key(incoming):
                raise ValueError(f"Conflicting metadata for file_id {incoming.file_id}")
            for index, peer_ids in incoming.chunk_locations.items():
                existing.chunk_locations.setdefault(index, set()).update(peer_ids)

    def add_chunk_holder(self, file_id: str, chunk_index: int, peer_id: str) -> None:
        """Record that a peer holds a verified chunk; duplicates are idempotent."""
        if not isinstance(peer_id, str) or not peer_id:
            raise ValueError("peer_id must be a non-empty string")
        with self._lock:
            manifest = self._manifests.get(file_id)
            if manifest is None:
                raise KeyError(f"Unknown file_id: {file_id}")
            if isinstance(chunk_index, bool) or not isinstance(chunk_index, int):
                raise ValueError("chunk_index must be an integer")
            if not 0 <= chunk_index < manifest.total_chunks:
                raise IndexError(f"chunk_index out of range: {chunk_index}")
            manifest.chunk_locations.setdefault(chunk_index, set()).add(peer_id)

    def remove_peer_from_all(self, peer_id: str) -> None:
        """Remove a departed peer from every chunk-holder set."""
        with self._lock:
            for manifest in self._manifests.values():
                for holders in manifest.chunk_locations.values():
                    holders.discard(peer_id)

    def remove_manifest(self, file_id: str) -> None:
        """Remove a manifest and its holder index after an aborted local upload."""
        with self._lock:
            self._manifests.pop(file_id, None)

    def get_manifest(self, file_id: str) -> FileManifest | None:
        """Return a detached snapshot, or ``None`` when the ID is unknown."""
        with self._lock:
            manifest = self._manifests.get(file_id)
            return manifest.copy() if manifest is not None else None

    def get_chunk_holders(self, file_id: str, chunk_index: int) -> tuple[str, ...]:
        """Return known peer IDs for one chunk as a stable sorted snapshot."""
        with self._lock:
            manifest = self._manifests.get(file_id)
            if manifest is None:
                return ()
            if isinstance(chunk_index, bool) or not isinstance(chunk_index, int):
                raise ValueError("chunk_index must be an integer")
            if not 0 <= chunk_index < manifest.total_chunks:
                raise IndexError(f"chunk_index out of range: {chunk_index}")
            return tuple(sorted(manifest.chunk_locations.get(chunk_index, set())))

    def get_under_replicated_chunks(
        self, min_replicas: int = REPLICATION_FACTOR
    ) -> list[tuple[str, int, set[str]]]:
        """Return ``(file_id, chunk_index, holders)`` below replica target."""
        if isinstance(min_replicas, bool) or not isinstance(min_replicas, int):
            raise ValueError("min_replicas must be a non-negative integer")
        if min_replicas < 0:
            raise ValueError("min_replicas must be a non-negative integer")
        with self._lock:
            under_replicated = []
            for file_id, manifest in self._manifests.items():
                for chunk_index in range(manifest.total_chunks):
                    holders = manifest.chunk_locations.get(chunk_index, set())
                    if len(holders) < min_replicas:
                        under_replicated.append((file_id, chunk_index, set(holders)))
            return under_replicated

    def to_json(self) -> str:
        """Serialize all manifests and current holder locations deterministically."""
        with self._lock:
            payload = {
                "manifests": [
                    self._manifests[file_id].to_dict()
                    for file_id in sorted(self._manifests)
                ]
            }
        return json.dumps(payload, separators=(",", ":"), sort_keys=True)

    @classmethod
    def from_json(cls, value: str) -> "ManifestRegistry":
        """Restore and validate a registry snapshot from JSON."""
        try:
            payload = json.loads(value)
        except (TypeError, json.JSONDecodeError) as exc:
            raise ValueError("registry JSON is invalid") from exc
        if not isinstance(payload, dict) or not isinstance(payload.get("manifests"), list):
            raise ValueError("registry JSON must contain a manifests array")
        registry = cls()
        for entry in payload["manifests"]:
            registry.register_manifest(FileManifest.from_dict(entry))
        return registry

    @staticmethod
    def _content_key(manifest: FileManifest) -> tuple[Any, ...]:
        return (
            manifest.filename,
            manifest.file_size,
            manifest.file_sha256,
            manifest.total_chunks,
            tuple(manifest.chunk_hashes),
        )
