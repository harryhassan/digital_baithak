"""Downloader registry adapter must expose locally held chunks as a source."""

from src.cli.app import _PeerAwareManifestRegistry
from src.membership.peer_table import PeerTable


class FakeRegistry:
    def get_chunk_holders(self, _file_id: str, _chunk_index: int) -> tuple[str, ...]:
        return ("LOCAL001", "REMOTE01")


def test_local_and_remote_chunk_holders_resolve_to_download_sources() -> None:
    peers = PeerTable()
    peers.upsert_peer("REMOTE01", "192.0.2.10", 9002)
    adapter = _PeerAwareManifestRegistry(FakeRegistry(), peers, "LOCAL001", 9001)

    sources = adapter.get_chunk_holders("file-id", 0)

    assert [(source.peer_id, source.address) for source in sources] == [
        ("LOCAL001", ("127.0.0.1", 9001)),
        ("REMOTE01", ("192.0.2.10", 9002)),
    ]
