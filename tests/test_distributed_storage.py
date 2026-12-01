"""Tests for chunk hashing, splitting, and safe file reassembly."""

import hashlib

import pytest

from src.protocol.constants import CHUNK_SIZE
from src.storage.chunker import ChunkData, FileChunker
from src.storage.manifest import FileManifest, ManifestRegistry


def test_split_file_uses_64_kib_chunks_and_hashes(tmp_path):
    source = tmp_path / "source.bin"
    contents = bytes(range(256)) * (CHUNK_SIZE // 256) + b"tail"
    source.write_bytes(contents)

    file_sha256, chunks = FileChunker.split_file(str(source))

    assert file_sha256 == hashlib.sha256(contents).hexdigest()
    assert len(chunks) == 2
    assert all(isinstance(chunk, ChunkData) for chunk in chunks)
    assert [chunk.index for chunk in chunks] == [0, 1]
    assert [len(chunk.data) for chunk in chunks] == [CHUNK_SIZE, 4]
    assert all(chunk.sha256 == hashlib.sha256(chunk.data).hexdigest() for chunk in chunks)


def test_split_file_supports_custom_positive_chunk_size(tmp_path):
    source = tmp_path / "source.bin"
    source.write_bytes(b"abcdefgh")

    file_sha256, chunks = FileChunker.split_file(str(source), chunk_size=3)

    assert file_sha256 == hashlib.sha256(b"abcdefgh").hexdigest()
    assert [chunk.data for chunk in chunks] == [b"abc", b"def", b"gh"]


def test_empty_file_has_empty_sha256_and_no_chunks(tmp_path):
    source = tmp_path / "empty.bin"
    source.write_bytes(b"")

    file_sha256, chunks = FileChunker.split_file(str(source))

    assert file_sha256 == hashlib.sha256(b"").hexdigest()
    assert chunks == []
    assert FileChunker.hash_file(str(source)) == file_sha256


def test_reassemble_writes_in_index_order_and_verifies(tmp_path):
    output = tmp_path / "assembled.bin"
    expected = b"first-second-third"
    chunks = {2: b"third", 0: b"first-", 1: b"second-"}

    assert FileChunker.reassemble_file(
        chunks, 3, hashlib.sha256(expected).hexdigest(), str(output)
    )
    assert output.read_bytes() == expected


def test_reassemble_rejects_bad_hash_without_replacing_existing_file(tmp_path):
    output = tmp_path / "existing.bin"
    output.write_bytes(b"keep existing content")

    assert not FileChunker.reassemble_file(
        {0: b"unverified"}, 1, hashlib.sha256(b"different").hexdigest(), str(output)
    )
    assert output.read_bytes() == b"keep existing content"
    assert list(tmp_path.iterdir()) == [output]


def test_reassemble_rejects_missing_chunk_without_creating_output(tmp_path):
    output = tmp_path / "missing.bin"

    assert not FileChunker.reassemble_file({0: b"only first"}, 2, "0" * 64, str(output))
    assert not output.exists()


def make_manifest(data: bytes = b"manifest test data") -> FileManifest:
    file_sha256 = hashlib.sha256(data).hexdigest()
    return FileManifest(
        file_id=file_sha256,
        filename="sample.bin",
        file_size=len(data),
        file_sha256=file_sha256,
        total_chunks=1,
        chunk_hashes=[hashlib.sha256(data).hexdigest()],
    )


def test_file_manifest_exposes_downloader_aliases_and_protocol_json():
    manifest = make_manifest()

    assert manifest.size == manifest.file_size
    assert manifest.chunk_size == CHUNK_SIZE
    assert manifest.to_dict()["size"] == len(b"manifest test data")
    assert manifest.to_dict()["chunk_count"] == 1
    assert manifest.to_dict()["chunk_sha256"] == manifest.chunk_hashes


def test_registry_register_is_idempotent_and_returns_detached_snapshot():
    registry = ManifestRegistry()
    manifest = make_manifest()
    registry.register_manifest(manifest)
    registry.register_manifest(manifest)

    snapshot = registry.get_manifest(manifest.file_id)
    assert snapshot is not None
    snapshot.chunk_hashes.clear()
    assert registry.get_manifest(manifest.file_id).chunk_hashes == [manifest.chunk_hashes[0]]


def test_registry_tracks_holders_removes_departed_peers_and_reports_replication():
    registry = ManifestRegistry()
    manifest = make_manifest()
    registry.register_manifest(manifest)
    registry.add_chunk_holder(manifest.file_id, 0, "PEER0001")
    registry.add_chunk_holder(manifest.file_id, 0, "PEER0001")
    assert registry.get_chunk_holders(manifest.file_id, 0) == ("PEER0001",)
    assert registry.get_under_replicated_chunks() == [(manifest.file_id, 0, {"PEER0001"})]

    registry.add_chunk_holder(manifest.file_id, 0, "PEER0002")
    assert registry.get_under_replicated_chunks() == []
    registry.remove_peer_from_all("PEER0001")
    assert registry.get_chunk_holders(manifest.file_id, 0) == ("PEER0002",)


def test_registry_json_round_trip_preserves_metadata_and_locations():
    registry = ManifestRegistry()
    manifest = make_manifest()
    manifest.chunk_locations = {0: {"PEER0001", "PEER0002"}}
    registry.register_manifest(manifest)

    restored = ManifestRegistry.from_json(registry.to_json())
    restored_manifest = restored.get_manifest(manifest.file_id)

    assert restored_manifest is not None
    assert restored_manifest.to_dict() == manifest.to_dict()


def test_manifest_rejects_invalid_file_identity_and_chunk_count():
    with pytest.raises(ValueError, match="file_id must equal file_sha256"):
        FileManifest(
            file_id="0" * 64,
            filename="bad.bin",
            file_size=3,
            file_sha256="1" * 64,
            total_chunks=1,
            chunk_hashes=["2" * 64],
        )

    with pytest.raises(ValueError, match="expected 1"):
        FileManifest(
            file_id="0" * 64,
            filename="bad.bin",
            file_size=3,
            file_sha256="0" * 64,
            total_chunks=0,
            chunk_hashes=[],
        )
