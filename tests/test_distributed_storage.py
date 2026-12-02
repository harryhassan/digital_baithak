"""Tests for chunk hashing, splitting, and safe file reassembly."""

import hashlib
import struct

import pytest

from src.protocol.constants import CHUNK_SIZE
from src.protocol.constants import HEADER_SIZE, MAX_UDP_PAYLOAD, MsgType
from src.protocol.packet import Packet
from src.membership.peer_table import PeerInfo, PeerTable
from src.storage.chunker import ChunkData, FileChunker
from src.storage.manifest import FileManifest, ManifestRegistry
from src.storage.replica_manager import ReplicaManager, ReplicaPlacementError


class FakeReliableTransport:
    """Capture reliable packets and dispatch registered message handlers."""

    def __init__(self, sender_id="LOCAL001"):
        self.sender_id = sender_id
        self.handlers = {}
        self.sent = []

    def register_handler(self, msg_type, handler):
        self.handlers.setdefault(MsgType(msg_type), []).append(handler)

    def send_reliable(self, packet, address):
        seq_num = len(self.sent) + 1
        packet.seq_num = seq_num
        self.sent.append((packet, address))
        return seq_num

    def wait_for_ack(self, seq_num, timeout=None):
        return True

    def deliver(self, packet, address=("127.0.0.1", 9000)):
        for handler in self.handlers.get(packet.msg_type, []):
            handler(packet, address)


def make_sized_manifest(chunks: list[bytes]) -> FileManifest:
    contents = b"".join(chunks)
    file_sha256 = hashlib.sha256(contents).hexdigest()
    return FileManifest(
        file_id=file_sha256,
        filename="replicated.bin",
        file_size=len(contents),
        file_sha256=file_sha256,
        total_chunks=len(chunks),
        chunk_hashes=[hashlib.sha256(chunk).hexdigest() for chunk in chunks],
    )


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


def test_replica_manager_stripes_chunks_and_caps_dbp_datagrams():
    chunks = [bytes([index]) * CHUNK_SIZE for index in range(4)]
    manifest = make_sized_manifest(chunks)
    peers = PeerTable()
    peers.upsert_peer("PEER0001", "127.0.0.1", 9001)
    peers.upsert_peer("PEER0002", "127.0.0.1", 9002)
    peers.upsert_peer("PEER0003", "127.0.0.1", 9003)
    transport = FakeReliableTransport()
    registry = ManifestRegistry()
    manager = ReplicaManager(transport, peers, registry)

    placement = manager.replicate_file(manifest, chunks)

    assert all(len(holders) == 2 for holders in placement.values())
    assert all(len(registry.get_chunk_holders(manifest.file_id, i)) == 2 for i in range(4))
    held_chunks = {
        peer_id: sum(peer_id in holders for holders in placement.values())
        for peer_id in {peer_id for holders in placement.values() for peer_id in holders}
    }
    assert all(count < len(chunks) for count in held_chunks.values())
    assert transport.sent[-1][0].msg_type == MsgType.FILE_ANNOUNCE
    chunk_packets = [packet for packet, _ in transport.sent if packet.msg_type == MsgType.CHUNK_STORE]
    assert chunk_packets
    assert all(HEADER_SIZE + len(packet.payload) <= MAX_UDP_PAYLOAD for packet in chunk_packets)
    assert all(len(packet.payload[:100]) == 100 for packet in chunk_packets)


def test_replica_manager_receiver_verifies_chunks_before_registering_holder():
    data = b"verified chunk bytes"
    manifest = make_sized_manifest([data])
    receiver = FakeReliableTransport("RECV0001")
    registry = ManifestRegistry()
    manager = ReplicaManager(receiver, PeerTable(), registry)
    envelope = struct.Struct("!32sI32sI16sHHII")

    bad_data = b"X" + data[1:]
    bad_packet = Packet(
        MsgType.CHUNK_STORE,
        1,
        "SOURCE01",
        envelope.pack(
            bytes.fromhex(manifest.file_id), 0, bytes.fromhex(manifest.chunk_hashes[0]),
            len(data), b"b" * 16, 0, 1, 0, len(bad_data),
        ) + bad_data,
    )
    receiver.deliver(bad_packet)
    assert manager.get_chunk(manifest.file_id, 0) is None
    assert registry.get_manifest(manifest.file_id) is None

    good_packet = Packet(
        MsgType.CHUNK_STORE,
        2,
        "SOURCE01",
        envelope.pack(
            bytes.fromhex(manifest.file_id), 0, bytes.fromhex(manifest.chunk_hashes[0]),
            len(data), b"g" * 16, 0, 1, 0, len(data),
        ) + data,
    )
    receiver.deliver(good_packet)
    assert manager.get_chunk(manifest.file_id, 0) == data
    assert registry.get_manifest(manifest.file_id) is None

    announcement = Packet.from_json(
        MsgType.FILE_ANNOUNCE,
        3,
        "SOURCE01",
        {
            "file_id": manifest.file_id,
            "name": manifest.filename,
            "size": manifest.file_size,
            "chunk_size": CHUNK_SIZE,
            "chunk_count": manifest.total_chunks,
            "file_sha256": manifest.file_sha256,
            "chunk_sha256": manifest.chunk_hashes,
        },
    )
    receiver.deliver(announcement)
    assert registry.get_chunk_holders(manifest.file_id, 0) == ("RECV0001",)


def test_replica_manager_rejects_impossible_full_file_striping():
    peers = PeerTable()
    peers.upsert_peer("PEER0001", "127.0.0.1", 9001)
    transport = FakeReliableTransport()
    manager = ReplicaManager(transport, peers, ManifestRegistry())

    with pytest.raises(ValueError, match="SHA-256"):
        manager.replicate_file(make_sized_manifest([b"original"]), [b"tampered"])

    with pytest.raises(ReplicaPlacementError, match="peer count"):
        manager.plan_placement(3)


def test_replica_manager_syncs_manifests_and_balanced_chunks_on_peer_join():
    chunks = [bytes([index + 10]) * CHUNK_SIZE for index in range(4)]
    manifest = make_sized_manifest(chunks)
    peers = PeerTable()
    peers.upsert_peer("OLDPEER1", "127.0.0.1", 9001)
    joining_peer = peers.upsert_peer("NEWPEER1", "127.0.0.1", 9002)
    transport = FakeReliableTransport("LOCAL001")
    registry = ManifestRegistry()
    registry.register_manifest(manifest)
    for chunk_index, chunk in enumerate(chunks):
        registry.add_chunk_holder(manifest.file_id, chunk_index, "LOCAL001")
    manager = ReplicaManager(
        transport,
        peers,
        registry,
        chunk_store={(manifest.file_id, index): chunk for index, chunk in enumerate(chunks)},
    )

    transferred = manager.on_peer_joined(joining_peer)

    assert transferred == {manifest.file_id: (0, 1)}
    sent_to_joiner = [entry for entry in transport.sent if entry[1] == joining_peer.address]
    assert sent_to_joiner[0][0].msg_type == MsgType.FILE_ANNOUNCE
    assert sent_to_joiner[-1][0].msg_type == MsgType.FILE_ANNOUNCE
    assert sum(packet.msg_type == MsgType.CHUNK_STORE for packet, _ in sent_to_joiner) == 4
    assert all(
        "NEWPEER1" in registry.get_chunk_holders(manifest.file_id, chunk_index)
        for chunk_index in (0, 1)
    )
    assert all(
        "NEWPEER1" not in registry.get_chunk_holders(manifest.file_id, chunk_index)
        for chunk_index in (2, 3)
    )
    updated_announcement = sent_to_joiner[-1][0].json_payload()
    assert updated_announcement["chunk_locations"]["0"] == ["LOCAL001", "NEWPEER1"]

    receiver_transport = FakeReliableTransport("NEWPEER1")
    receiver_registry = ManifestRegistry()
    receiver = ReplicaManager(receiver_transport, PeerTable(), receiver_registry)
    for packet, address in sent_to_joiner:
        receiver_transport.deliver(packet, address)
    assert receiver.get_chunk(manifest.file_id, 0) == chunks[0]
    assert receiver.get_chunk(manifest.file_id, 1) == chunks[1]
    assert receiver.get_chunk(manifest.file_id, 2) is None
    assert receiver_registry.get_chunk_holders(manifest.file_id, 0) == (
        "LOCAL001",
        "NEWPEER1",
    )

    packet_count = len(transport.sent)
    assert manager.sync_peer("NEWPEER1") == {manifest.file_id: ()}
    assert not any(
        packet.msg_type == MsgType.CHUNK_STORE
        for packet, _ in transport.sent[packet_count:]
    )
