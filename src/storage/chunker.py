"""File chunking and SHA-256 integrity helpers for distributed storage."""

from dataclasses import dataclass
import hashlib
import os
import tempfile

from src.protocol.constants import CHUNK_SIZE


@dataclass(frozen=True)
class ChunkData:
    """One indexed file chunk and its SHA-256 digest."""

    index: int
    data: bytes
    sha256: str


class FileChunker:
    """Split files into fixed-size chunks and verify reassembled output."""

    chunk_size: int = CHUNK_SIZE

    @staticmethod
    def _validate_chunk_size(chunk_size: int) -> None:
        if isinstance(chunk_size, bool) or not isinstance(chunk_size, int):
            raise ValueError("chunk_size must be a positive integer")
        if chunk_size <= 0:
            raise ValueError("chunk_size must be a positive integer")

    @staticmethod
    def hash_chunk(data: bytes) -> str:
        """Return the lowercase SHA-256 hex digest of a chunk."""
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise ValueError("data must be bytes-like")
        return hashlib.sha256(data).hexdigest()

    @staticmethod
    def hash_file(filepath: str) -> str:
        """Hash a file incrementally without loading it all into memory."""
        digest = hashlib.sha256()
        with open(filepath, "rb") as source:
            while block := source.read(CHUNK_SIZE):
                digest.update(block)
        return digest.hexdigest()

    @staticmethod
    def split_file(
        filepath: str, chunk_size: int = CHUNK_SIZE
    ) -> tuple[str, list[ChunkData]]:
        """Read a file into indexed chunks and return its whole-file digest."""
        FileChunker._validate_chunk_size(chunk_size)
        file_digest = hashlib.sha256()
        chunks: list[ChunkData] = []

        with open(filepath, "rb") as source:
            index = 0
            while data := source.read(chunk_size):
                file_digest.update(data)
                chunks.append(
                    ChunkData(
                        index=index,
                        data=data,
                        sha256=FileChunker.hash_chunk(data),
                    )
                )
                index += 1

        return file_digest.hexdigest(), chunks

    @staticmethod
    def reassemble_file(
        chunks: dict[int, bytes],
        total_chunks: int,
        expected_file_sha256: str,
        output_path: str,
    ) -> bool:
        """Write chunks in index order and atomically keep only verified output.

        Returns ``False`` when the chunk set is incomplete or the final digest
        does not match. Filesystem errors are allowed to propagate to the caller.
        """
        if isinstance(total_chunks, bool) or not isinstance(total_chunks, int):
            raise ValueError("total_chunks must be a non-negative integer")
        if total_chunks < 0:
            raise ValueError("total_chunks must be a non-negative integer")
        if not isinstance(chunks, dict):
            raise ValueError("chunks must be a dictionary of index to bytes")
        if not isinstance(expected_file_sha256, str) or len(expected_file_sha256) != 64:
            return False
        try:
            expected_digest = bytes.fromhex(expected_file_sha256)
        except ValueError:
            return False
        if len(expected_digest) != hashlib.sha256().digest_size:
            return False

        if any(isinstance(index, bool) or not isinstance(index, int) for index in chunks):
            return False
        expected_indices = set(range(total_chunks))
        if set(chunks) != expected_indices:
            return False
        if any(not isinstance(data, bytes) for data in chunks.values()):
            return False

        destination = os.path.abspath(output_path)
        directory = os.path.dirname(destination)
        prefix = f".{os.path.basename(destination)}."
        file_descriptor, temporary_path = tempfile.mkstemp(
            prefix=prefix, suffix=".tmp", dir=directory
        )
        try:
            file_digest = hashlib.sha256()
            with os.fdopen(file_descriptor, "wb") as output:
                for index in range(total_chunks):
                    data = chunks[index]
                    output.write(data)
                    file_digest.update(data)

            if file_digest.hexdigest() != expected_file_sha256.lower():
                return False

            os.replace(temporary_path, destination)
            temporary_path = ""
            return True
        finally:
            if temporary_path:
                try:
                    os.unlink(temporary_path)
                except FileNotFoundError:
                    pass
