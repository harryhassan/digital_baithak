"""Tests for chunk hashing, splitting, and safe file reassembly."""

import hashlib
import struct

import pytest

from src.protocol.constants import CHUNK_SIZE
from src.protocol.constants import (
    HEADER_SIZE,
    MAX_UDP_DATAGRAM_SIZE,
    MAX_UDP_PAYLOAD,
    MsgType,
)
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


class RoutedFakeReliableTransport(FakeReliableTransport):
    """Route fake reliable packets to another peer's registered handlers."""

    def __init__(self, sender_id: str, address: tuple[str, int]):
        super().__init__(sender_id)
        self.address = address
        self.routes: dict[tuple[str, int], RoutedFakeReliableTransport] = {}

    def send_reliable(self, packet, address):
        seq_num = super().send_reliable(packet, address)
        receiver = self.routes.get(address)
        if receiver is not None:
            receiver.deliver(packet, self.address)
        return seq_num


def make_routed_cluster(peer_ids: list[str]):
    addresses = {
        peer_id: ("127.0.0.1", 9100 + index)
        for index, peer_id in enumerate(peer_ids)
    }
    transports = {
        peer_id: RoutedFakeReliableTransport(peer_id, addresses[peer_id])
        for peer_id in peer_ids
    }
    for transport in transports.values():
        transport.routes = {
            addresses[peer_id]: peer_transport
            for peer_id, peer_transport in transports.items()
            if peer_transport is not transport
        }

    peer_tables = {}
    registries = {}
    managers = {}
    for peer_id in peer_ids:
        peer_table = PeerTable()
        for other_id in peer_ids:
            if other_id != peer_id:
                peer_table.upsert_peer(other_id, *addresses[other_id])
        registry = ManifestRegistry()
        peer_tables[peer_id] = peer_table
        registries[peer_id] = registry
        managers[peer_id] = ReplicaManager(transports[peer_id], peer_table, registry)
    return addresses, transports, peer_tables, registries, managers


def make_2_5_mib_source(tmp_path):
    source = tmp_path / "2_5_mib.bin"
    file_size = 2_621_440
    source.write_bytes(bytes(range(256)) * (file_size // 256))
    file_sha256, chunks = FileChunker.split_file(str(source))
    return source, file_sha256, chunks


def make_manifest_for_file(source, file_sha256, chunks):
    return FileManifest(
        file_id=file_sha256,
        filename=source.name,
        file_size=source.stat().st_size,
        file_sha256=file_sha256,
        total_chunks=len(chunks),
        chunk_hashes=[chunk.sha256 for chunk in chunks],
    )


def test_2_5_mib_file_splits_into_40_64_kib_chunks(tmp_path):
    source, file_sha256, chunks = make_2_5_mib_source(tmp_path)

    assert source.stat().st_size == 2_621_440
    assert file_sha256 == hashlib.sha256(source.read_bytes()).hexdigest()
    assert len(chunks) == 40
    assert [chunk.index for chunk in chunks] == list(range(40))
    assert all(len(chunk.data) == CHUNK_SIZE for chunk in chunks)
    assert all(chunk.sha256 == hashlib.sha256(chunk.data).hexdigest() for chunk in chunks)


def test_four_peer_cluster_has_two_replicas_without_full_file_peer(tmp_path):
    source, file_sha256, chunks = make_2_5_mib_source(tmp_path)
    peer_ids = ["PEER0001", "PEER0002", "PEER0003", "PEER0004"]
    _, _, _, registries, managers = make_routed_cluster(peer_ids)
    manifest = make_manifest_for_file(source, file_sha256, chunks)

    managers[peer_ids[0]].replicate_file(manifest, chunks)

    source_registry = registries[peer_ids[0]]
    assert all(
        len(source_registry.get_chunk_holders(file_sha256, index)) >= 2
        for index in range(40)
    )
    peer_chunk_counts = {
        peer_id: sum(
            peer_id in source_registry.get_chunk_holders(file_sha256, index)
            for index in range(40)
        )
        for peer_id in peer_ids
    }
    assert all(count < 40 for count in peer_chunk_counts.values())


def test_chunk_store_packets_fit_a_lan_safe_udp_datagram():
    peer_ids = ["PEER0001", "PEER0002", "PEER0003"]
    _, transports, _, _, managers = make_routed_cluster(peer_ids)
    contents = b"x" * CHUNK_SIZE
    chunk = ChunkData(0, contents, hashlib.sha256(contents).hexdigest())
    manifest = make_sized_manifest([contents])

    managers[peer_ids[0]].replicate_file(manifest, [chunk])

    chunk_packets = [
        packet
        for packet, _address in transports[peer_ids[0]].sent
        if packet.msg_type == MsgType.CHUNK_STORE
    ]
    assert len(chunk_packets) > 1
    assert all(len(packet.pack()) <= MAX_UDP_DATAGRAM_SIZE for packet in chunk_packets)


def test_fifth_peer_join_gets_manifest_and_balanced_chunk_share(tmp_path):
    source, file_sha256, chunks = make_2_5_mib_source(tmp_path)
    existing_ids = ["PEER0001", "PEER0002", "PEER0003", "PEER0004"]
    addresses, transports, peer_tables, registries, managers = make_routed_cluster(existing_ids)
    manifest = make_manifest_for_file(source, file_sha256, chunks)
    managers[existing_ids[0]].replicate_file(manifest, chunks)

    joining_id = "PEER0005"
    joining_address = ("127.0.0.1", 9100 + len(existing_ids))
    addresses[joining_id] = joining_address
    joining_transport = RoutedFakeReliableTransport(joining_id, joining_address)
    joining_transport.routes = {
        addresses[peer_id]: transports[peer_id] for peer_id in existing_ids
    }
    for transport in transports.values():
        transport.routes[joining_address] = joining_transport
    joining_peer_table = PeerTable()
    for peer_id in existing_ids:
        joining_peer_table.upsert_peer(peer_id, *addresses[peer_id])
    joining_registry = ManifestRegistry()
    joining_manager = ReplicaManager(joining_transport, joining_peer_table, joining_registry)

    for peer_table in peer_tables.values():
        peer_table.upsert_peer(joining_id, *joining_address)
    joining_peer = peer_tables[existing_ids[0]].get_peer(joining_id)
    assert joining_peer is not None

    managers[existing_ids[0]].on_peer_joined(joining_peer)
    transferred_chunks = {
        index
        for index in range(40)
        if joining_manager.get_chunk(file_sha256, index) is not None
    }

    received_manifest = joining_registry.get_manifest(file_sha256)
    assert received_manifest is not None
    assert received_manifest.filename == source.name
    assert received_manifest.total_chunks == 40
    assert 10 <= len(transferred_chunks) <= 22
    assert len(transferred_chunks) < 40
    assert all(
        hashlib.sha256(joining_manager.get_chunk(file_sha256, index)).hexdigest()
        == chunks[index].sha256
        for index in transferred_chunks
    )
    assert all(
        joining_id in registries[existing_ids[0]].get_chunk_holders(file_sha256, index)
        for index in transferred_chunks
    )
    assert all(
        len(registries[existing_ids[0]].get_chunk_holders(file_sha256, index)) >= 2
        for index in range(40)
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
    assert all(len(packet.pack()) <= MAX_UDP_DATAGRAM_SIZE for packet in chunk_packets)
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


def test_two_peer_mode_keeps_one_balanced_copy_per_chunk():
    peers = PeerTable()
    peers.upsert_peer("PEER0001", "127.0.0.1", 9001)
    transport = FakeReliableTransport()
    manager = ReplicaManager(transport, peers, ManifestRegistry())

    with pytest.raises(ValueError, match="SHA-256"):
        manager.replicate_file(make_sized_manifest([b"original"]), [b"tampered"])

    placement = manager.plan_placement(8)
    assert all(len(holders) == 1 for holders in placement.values())
    assert set().union(*map(set, placement.values())) == {"LOCAL001", "PEER0001"}

    no_remote_peers = ReplicaManager(
        FakeReliableTransport("ALONE001"), PeerTable(), ManifestRegistry()
    )
    with pytest.raises(ReplicaPlacementError, match="at least two"):
        no_remote_peers.plan_placement(3)

    three_peer_table = PeerTable()
    three_peer_table.upsert_peer("PEER0001", "127.0.0.1", 9001)
    three_peer_table.upsert_peer("PEER0002", "127.0.0.1", 9002)
    three_peer_manager = ReplicaManager(
        FakeReliableTransport("LOCAL001"), three_peer_table, ManifestRegistry()
    )
    tiny_file_plan = three_peer_manager.plan_placement(2)
    assert all(len(holders) == 2 for holders in tiny_file_plan.values())


def test_two_peer_share_registers_one_holder_for_each_chunk():
    peer_ids = ["PEER0001", "PEER0002"]
    _, _, _, registries, managers = make_routed_cluster(peer_ids)
    chunks = [bytes([index + 1]) * CHUNK_SIZE for index in range(2)]
    manifest = make_sized_manifest(chunks)

    managers[peer_ids[0]].replicate_file(manifest, chunks)

    source_registry = registries[peer_ids[0]]
    for index in range(2):
        holders = source_registry.get_chunk_holders(manifest.file_id, index)
        assert len(holders) == 1
        assert holders[0] in peer_ids
    assert set(managers[peer_ids[0]].chunk_store) | set(managers[peer_ids[1]].chunk_store) == {
        (manifest.file_id, index) for index in range(2)
    }


def test_upload_replans_when_a_replica_stops_acknowledging_mid_chunk():
    peer_ids = ["PEER0001", "PEER0002", "PEER0003", "PEER0004"]
    addresses, transports, tables, registries, managers = make_routed_cluster(peer_ids)

    class DropsFirstReplicaAck(RoutedFakeReliableTransport):
        def __init__(self):
            super().__init__(peer_ids[0], addresses[peer_ids[0]])
            self.routes = transports[peer_ids[0]].routes
            self.dropped = False

        def wait_for_ack(self, seq_num, timeout=None):
            packet, address = self.sent[seq_num - 1]
            if (
                not self.dropped
                and packet.msg_type == MsgType.CHUNK_STORE
                and address == addresses[peer_ids[1]]
            ):
                self.dropped = True
                return False
            return True

    flaky_transport = DropsFirstReplicaAck()
    managers[peer_ids[0]]._transport = flaky_transport
    contents = b"x" * CHUNK_SIZE
    manifest = make_sized_manifest([contents])
    progress = []

    assignments = managers[peer_ids[0]].replicate_file(
        manifest,
        [contents],
        progress_callback=lambda current, total, state: progress.append(
            (current, total, state)
        ),
    )

    assert flaky_transport.dropped
    assert tables[peer_ids[0]].get_peer(peer_ids[1]) is None
    assert len(assignments[0]) == 2
    assert peer_ids[1] not in registries[peer_ids[0]].get_chunk_holders(
        manifest.file_id, 0
    )
    assert progress[-1] == (CHUNK_SIZE, CHUNK_SIZE, "completed")
    assert any(state == "retrying" for _current, _total, state in progress)


def test_failed_two_peer_upload_discards_incomplete_manifest_and_local_chunks():
    peer_ids = ["PEER0001", "PEER0002"]
    addresses, transports, tables, registries, managers = make_routed_cluster(peer_ids)

    class DropsEveryReplicaAck(RoutedFakeReliableTransport):
        def __init__(self):
            super().__init__(peer_ids[1], addresses[peer_ids[1]])
            self.routes = transports[peer_ids[1]].routes

        def wait_for_ack(self, seq_num, timeout=None):
            return False

    flaky_transport = DropsEveryReplicaAck()
    manager = managers[peer_ids[1]]
    manager._transport = flaky_transport
    contents = b"incomplete transfer"
    manifest = make_sized_manifest([contents])

    with pytest.raises(ReplicaPlacementError, match="at least two"):
        manager.replicate_file(manifest, [contents])

    assert registries[peer_ids[1]].get_manifest(manifest.file_id) is None
    assert not manager.chunk_store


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
    assert sum(packet.msg_type == MsgType.CHUNK_STORE for packet, _ in sent_to_joiner) > 4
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


def assert_seed_manifests_are_replicated(registry, manifests, peer_ids):
    for manifest in manifests:
        stored = registry.get_manifest(manifest.file_id)
        assert stored is not None
        assert stored.total_chunks == manifest.total_chunks
        assert all(
            len(registry.get_chunk_holders(manifest.file_id, index)) >= 2
            for index in range(manifest.total_chunks)
        )
        assert all(
            sum(
                peer_id in registry.get_chunk_holders(manifest.file_id, index)
                for index in range(manifest.total_chunks)
            )
            < manifest.total_chunks
            for peer_id in peer_ids
        )


def test_seed_default_shared_files_creates_deterministic_replicated_samples(
    tmp_path, monkeypatch
):
    peer_ids = ["PEER0001", "PEER0002", "PEER0003"]
    _, transports, _, registries, managers = make_routed_cluster(peer_ids)
    monkeypatch.setattr("pathlib.Path.home", lambda: tmp_path)

    manifests = managers[peer_ids[0]].seed_default_shared_files(
        peer_ids[0], count=2, size_mb=2.0
    )

    shared_dir = tmp_path / ".digital_baithak" / "shared" / peer_ids[0]
    files = sorted(shared_dir.iterdir())
    assert len(manifests) == 2
    assert len(files) == 2
    assert all(path.stat().st_size >= 2 * 1024 * 1024 for path in files)
    file_snapshots = {
        path.name: (path.read_bytes(), path.stat().st_mtime_ns) for path in files
    }
    sent_count = len(transports[peer_ids[0]].sent)

    repeated = managers[peer_ids[0]].seed_default_shared_files(
        peer_ids[0], count=2, size_mb=2.0
    )

    assert [manifest.file_id for manifest in repeated] == [
        manifest.file_id for manifest in manifests
    ]
    assert {
        path.name: (path.read_bytes(), path.stat().st_mtime_ns)
        for path in sorted(shared_dir.iterdir())
    } == file_snapshots
    assert len(transports[peer_ids[0]].sent) == sent_count
    assert_seed_manifests_are_replicated(registries[peer_ids[0]], manifests, peer_ids)


def test_seed_default_shared_files_reuses_existing_files_without_overwriting(
    tmp_path,
):
    peer_ids = ["PEER0001", "PEER0002", "PEER0003", "PEER0004"]
    _, transports, _, registries, managers = make_routed_cluster(peer_ids)
    shared_dir = tmp_path / "shared"
    shared_dir.mkdir()
    existing_file = shared_dir / "my_existing_file.bin"
    existing_contents = bytes(range(256)) * (CHUNK_SIZE * 32 // 256)
    existing_file.write_bytes(existing_contents)
    original_mtime = existing_file.stat().st_mtime_ns

    manifests = managers[peer_ids[0]].seed_default_shared_files(
        shared_dir, peer_id=peer_ids[0], count=2, size_mb=2.0
    )

    assert len(manifests) == 2
    assert any(
        manifest.file_sha256 == hashlib.sha256(existing_contents).hexdigest()
        for manifest in manifests
    )
    assert len(list(shared_dir.iterdir())) == 2
    assert existing_file.read_bytes() == existing_contents
    assert existing_file.stat().st_mtime_ns == original_mtime
    assert_seed_manifests_are_replicated(registries[peer_ids[0]], manifests, peer_ids)

    sent_count = len(transports[peer_ids[0]].sent)
    managers[peer_ids[0]].seed_default_shared_files(
        shared_dir, peer_id=peer_ids[0], count=2, size_mb=2.0
    )
    assert existing_file.read_bytes() == existing_contents
    assert existing_file.stat().st_mtime_ns == original_mtime
    assert len(list(shared_dir.iterdir())) == 2
    assert len(transports[peer_ids[0]].sent) == sent_count


def test_replicate_file_excludes_failed_peer_even_if_readded_during_retry():
    peer_ids = ["PEER0001", "PEER0002", "PEER0003", "PEER0004"]
    addresses, transports, tables, registries, managers = make_routed_cluster(peer_ids)

    class AlwaysFailsPeer2(RoutedFakeReliableTransport):
        def __init__(self):
            super().__init__(peer_ids[0], addresses[peer_ids[0]])
            self.routes = transports[peer_ids[0]].routes
            self.peer2_attempts = 0

        def wait_for_ack(self, seq_num, timeout=None):
            packet, address = self.sent[seq_num - 1]
            if packet.msg_type == MsgType.CHUNK_STORE and address == addresses[peer_ids[1]]:
                self.peer2_attempts += 1
                return False
            return True

    flaky_transport = AlwaysFailsPeer2()
    managers[peer_ids[0]]._transport = flaky_transport
    contents = b"r" * CHUNK_SIZE
    manifest = make_sized_manifest([contents])
    retry_count = 0

    def on_progress(_current, _total, state):
        nonlocal retry_count
        if state == "retrying":
            retry_count += 1
            # Simulate background discovery re-adding PEER0002 immediately.
            host, port = addresses[peer_ids[1]]
            tables[peer_ids[0]].upsert_peer(peer_ids[1], host, port)

    assignments = managers[peer_ids[0]].replicate_file(
        manifest,
        [contents],
        progress_callback=on_progress,
    )

    assert retry_count == 1
    assert flaky_transport.peer2_attempts == 1
    assert peer_ids[1] not in assignments[0]
    assert peer_ids[1] not in registries[peer_ids[0]].get_chunk_holders(manifest.file_id, 0)
    assert len(assignments[0]) == 2


def test_sync_peer_skips_in_progress_upload():
    chunks = [bytes([index + 1]) * CHUNK_SIZE for index in range(2)]
    manifest = make_sized_manifest(chunks)
    peers = PeerTable()
    peers.upsert_peer("NEWPEER1", "127.0.0.1", 9002)
    transport = FakeReliableTransport("LOCAL001")
    registry = ManifestRegistry()
    registry.register_manifest(manifest)
    for chunk_index in range(len(chunks)):
        registry.add_chunk_holder(manifest.file_id, chunk_index, "LOCAL001")
    manager = ReplicaManager(
        transport,
        peers,
        registry,
        chunk_store={(manifest.file_id, index): chunk for index, chunk in enumerate(chunks)},
    )
    manager._replicating_files.add(manifest.file_id)

    transferred = manager.sync_peer("NEWPEER1")

    assert transferred == {}
    assert transport.sent == []
