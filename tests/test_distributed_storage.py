"""Tests for chunk hashing, splitting, and safe file reassembly."""

import hashlib

from src.protocol.constants import CHUNK_SIZE
from src.storage.chunker import ChunkData, FileChunker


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
