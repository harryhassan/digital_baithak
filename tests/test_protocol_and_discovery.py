"""Tests for DBP v1 protocol constants, packet codec, reliable UDP ARQ, and peer discovery."""

import hashlib
import socket
import struct
import threading
import time

import pytest

from src.chat.chat_manager import ChatManager
from src.membership.discovery import PeerDiscovery
from src.membership.heartbeat import HeartbeatMonitor
from src.membership.peer_table import PeerInfo, PeerTable
from src.protocol.constants import (
    ACK_TIMEOUT,
    CHUNK_SIZE,
    HEADER_FORMAT,
    HEADER_SIZE,
    HEARTBEAT_INTERVAL,
    MAGIC_BYTE,
    MAX_RETRIES,
    MAX_UDP_PAYLOAD,
    PEER_TIMEOUT,
    PROTOCOL_VERSION,
    REPLICATION_FACTOR,
    MsgType,
)
from src.protocol.packet import Packet
from src.protocol.reliable_udp import ReliableUDPSocket
from src.storage.chunker import ChunkData
from src.storage.manifest import FileManifest, ManifestRegistry
from src.storage.replica_manager import ReplicaManager


def test_protocol_header_constants() -> None:
    """Verify 20-byte big-endian header format and protocol magic/version."""
    assert MAGIC_BYTE == 0xDB
    assert PROTOCOL_VERSION == 0x01
    assert HEADER_FORMAT == "!BBHII8s"
    assert HEADER_SIZE == 20
    assert struct.calcsize(HEADER_FORMAT) == HEADER_SIZE


def test_protocol_tuning_constants() -> None:
    """Verify transport, chunking, replication, and liveness constants."""
    assert MAX_UDP_PAYLOAD == 60000
    assert CHUNK_SIZE == 65536
    assert REPLICATION_FACTOR == 2
    assert HEARTBEAT_INTERVAL == 2.0
    assert PEER_TIMEOUT == 6.0
    assert ACK_TIMEOUT == 0.25
    assert MAX_RETRIES == 8


def test_msg_type_enum_values() -> None:
    """Verify all DBP v1 MsgType codes match the wire specification."""
    expected = {
        "JOIN": 0x01,
        "PEER_LIST": 0x02,
        "HEARTBEAT": 0x03,
        "LEAVE": 0x04,
        "CHAT_MSG": 0x05,
        "ACK": 0x06,
        "FILE_ANNOUNCE": 0x07,
        "CHUNK_STORE": 0x08,
        "CHUNK_REQUEST": 0x09,
        "CHUNK_DATA": 0x0A,
        "PRIVATE_MSG": 0x0B,
        "TRANSFER_STATUS": 0x0C,
    }
    assert {m.name: m.value for m in MsgType} == expected


def test_packet_binary_roundtrip_all_types() -> None:
    """Verify big-endian packing and unpacking across every MsgType."""
    for idx, msg_type in enumerate(MsgType, start=1):
        pkt = Packet(
            msg_type=msg_type,
            seq_num=idx * 100,
            sender_id="a1b2c3d4",
            payload=b"\x00\x01hello\xff",
        )
        raw = pkt.pack()
        assert len(raw) == HEADER_SIZE + len(pkt.payload)
        magic, version, raw_type, seq_num, payload_len, sender_raw = struct.unpack(
            HEADER_FORMAT, raw[:HEADER_SIZE]
        )
        assert magic == MAGIC_BYTE
        assert version == PROTOCOL_VERSION
        assert raw_type == int(msg_type)
        assert seq_num == idx * 100
        assert payload_len == 8
        assert sender_raw == b"a1b2c3d4"

        restored = Packet.unpack(raw)
        assert restored == pkt


def test_packet_json_roundtrip() -> None:
    """Verify JSON payload helper encoding and decoding."""
    body = {"peer": "Hassan", "port": 9001, "tags": ["p2p", "udp"]}
    pkt = Packet.from_json(MsgType.CHAT_MSG, seq_num=42, sender_id="deadbeef", obj=body)
    raw = pkt.pack()
    restored = Packet.unpack(raw)
    assert restored.msg_type == MsgType.CHAT_MSG
    assert restored.seq_num == 42
    assert restored.sender_id == "deadbeef"
    assert restored.json_payload() == body


def test_packet_sender_id_padding_and_truncation() -> None:
    """Verify short sender IDs are padded cleanly and long IDs safely truncated to 8B."""
    short_pkt = Packet(MsgType.HEARTBEAT, seq_num=1, sender_id="p1", payload=b"")
    assert Packet.unpack(short_pkt.pack()).sender_id == "p1"

    long_pkt = Packet(MsgType.HEARTBEAT, seq_num=2, sender_id="1234567890abcdef", payload=b"")
    assert Packet.unpack(long_pkt.pack()).sender_id == "12345678"


def test_packet_unpack_rejects_malformed_inputs() -> None:
    """Verify ValueError is raised on truncated headers, bad magic/version, or length mismatch."""
    with pytest.raises(ValueError, match="Truncated"):
        Packet.unpack(b"\xdb\x01\x00\x01" * 3)

    bad_magic = struct.pack(HEADER_FORMAT, 0xAA, PROTOCOL_VERSION, MsgType.JOIN, 1, 0, b"a1b2c3d4")
    with pytest.raises(ValueError, match="magic"):
        Packet.unpack(bad_magic)

    bad_version = struct.pack(HEADER_FORMAT, MAGIC_BYTE, 0x02, MsgType.JOIN, 1, 0, b"a1b2c3d4")
    with pytest.raises(ValueError, match="version"):
        Packet.unpack(bad_version)

    bad_type = struct.pack(HEADER_FORMAT, MAGIC_BYTE, PROTOCOL_VERSION, 0x9999, 1, 0, b"a1b2c3d4")
    with pytest.raises(ValueError, match="message type"):
        Packet.unpack(bad_type)

    bad_len_short = (
        struct.pack(HEADER_FORMAT, MAGIC_BYTE, PROTOCOL_VERSION, MsgType.CHAT_MSG, 1, 10, b"a1b2c3d4")
        + b"abc"
    )
    with pytest.raises(ValueError, match="length mismatch"):
        Packet.unpack(bad_len_short)

    bad_len_trailing = (
        struct.pack(HEADER_FORMAT, MAGIC_BYTE, PROTOCOL_VERSION, MsgType.CHAT_MSG, 1, 2, b"a1b2c3d4")
        + b"abcd"
    )
    with pytest.raises(ValueError, match="length mismatch"):
        Packet.unpack(bad_len_trailing)


def test_packet_json_payload_rejects_invalid_json() -> None:
    """Verify json_payload raises ValueError on binary or non-object JSON payloads."""
    raw_pkt = Packet(MsgType.ACK, seq_num=5, sender_id="11223344", payload=b"\xff\xfe")
    with pytest.raises(ValueError, match="UTF-8 JSON"):
        raw_pkt.json_payload()

    list_pkt = Packet.from_json(MsgType.ACK, seq_num=6, sender_id="11223344", obj=[1, 2, 3])
    with pytest.raises(ValueError, match="JSON object"):
        list_pkt.json_payload()


def test_reliable_udp_delivery_and_ack_clears_buffer() -> None:
    """Verify send_reliable delivers packet and clears unacked_buffer on ACK."""
    received: list[Packet] = []
    got_msg = threading.Event()

    with (
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="aaaa1111") as peer_a,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="bbbb2222") as peer_b,
    ):
        def on_chat(pkt: Packet, _addr: tuple[str, int]) -> None:
            received.append(pkt)
            got_msg.set()

        peer_b.register_handler(MsgType.CHAT_MSG, on_chat)
        pkt = Packet.from_json(
            MsgType.CHAT_MSG,
            seq_num=0,
            sender_id=peer_a.sender_id,
            obj={"text": "Salam Baithak"},
        )
        seq = peer_a.send_reliable(pkt, peer_b.local_addr)
        assert got_msg.wait(timeout=2.0)
        assert peer_a.wait_for_ack(seq, timeout=2.0)
        assert seq not in peer_a.unacked_buffer
        assert len(received) == 1
        assert received[0].json_payload() == {"text": "Salam Baithak"}


def test_reliable_udp_retransmits_under_packet_loss() -> None:
    """Verify ARQ retransmits after ACK_TIMEOUT when initial datagrams are dropped."""
    received: list[Packet] = []
    got_msg = threading.Event()
    send_attempts = 0

    with (
        ReliableUDPSocket(
            host="127.0.0.1",
            port=0,
            sender_id="aaaa1111",
            ack_timeout=0.05,
            max_retries=5,
        ) as peer_a,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="bbbb2222") as peer_b,
    ):
        orig_raw_send = peer_a._raw_send

        def drop_first_two(data: bytes, addr: tuple[str, int]) -> None:
            nonlocal send_attempts
            send_attempts += 1
            if send_attempts <= 2:
                return
            orig_raw_send(data, addr)

        peer_a._raw_send = drop_first_two  # type: ignore[method-assign]

        def on_chat(pkt: Packet, _addr: tuple[str, int]) -> None:
            received.append(pkt)
            got_msg.set()

        peer_b.register_handler(MsgType.CHAT_MSG, on_chat)
        pkt = Packet.from_json(
            MsgType.CHAT_MSG,
            seq_num=0,
            sender_id=peer_a.sender_id,
            obj={"text": "Retry succeeds"},
        )
        seq = peer_a.send_reliable(pkt, peer_b.local_addr)
        assert got_msg.wait(timeout=2.0)
        assert peer_a.wait_for_ack(seq, timeout=2.0)
        assert send_attempts >= 3
        assert len(received) == 1


def test_reliable_udp_duplicate_suppression_still_sends_ack() -> None:
    """Verify duplicate packets are ACKed again without double application delivery."""
    delivered: list[Packet] = []
    first_delivered = threading.Event()

    with ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="bbbb2222") as peer_b:
        def on_chat(pkt: Packet, _addr: tuple[str, int]) -> None:
            delivered.append(pkt)
            first_delivered.set()

        peer_b.register_handler(MsgType.CHAT_MSG, on_chat)

        raw_sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        raw_sender.settimeout(2.0)
        try:
            dup_pkt = Packet.from_json(
                MsgType.CHAT_MSG,
                seq_num=77,
                sender_id="cccc3333",
                obj={"text": "Only once"},
            ).pack()

            raw_sender.sendto(dup_pkt, peer_b.local_addr)
            assert first_delivered.wait(timeout=2.0)
            ack1, _ = raw_sender.recvfrom(1024)
            assert Packet.unpack(ack1).msg_type == MsgType.ACK
            assert Packet.unpack(ack1).seq_num == 77

            raw_sender.sendto(dup_pkt, peer_b.local_addr)
            ack2, _ = raw_sender.recvfrom(1024)
            assert Packet.unpack(ack2).msg_type == MsgType.ACK
            assert Packet.unpack(ack2).seq_num == 77
        finally:
            raw_sender.close()

        assert len(delivered) == 1


def test_reliable_udp_retry_exhaustion_and_malformed_datagram() -> None:
    """Verify retry exhaustion fires failure callback and malformed UDP packets are ignored."""
    failed_seqs: list[int] = []
    failed_event = threading.Event()
    valid_received: list[Packet] = []
    valid_event = threading.Event()

    with (
        ReliableUDPSocket(
            host="127.0.0.1",
            port=0,
            sender_id="aaaa1111",
            ack_timeout=0.03,
            max_retries=2,
        ) as peer_a,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="bbbb2222") as peer_b,
    ):
        # Grab an unused port and close it so no ACK ever returns
        sink = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sink.bind(("127.0.0.1", 0))
        unused_addr = sink.getsockname()
        sink.close()

        def on_fail(seq_num: int, _addr: tuple[str, int]) -> None:
            failed_seqs.append(seq_num)
            failed_event.set()

        seq = peer_a.send_reliable(
            Packet.from_json(MsgType.CHAT_MSG, 0, peer_a.sender_id, {"text": "lost"}),
            unused_addr,
            on_failure=on_fail,
        )
        assert failed_event.wait(timeout=2.0)
        assert failed_seqs == [seq]
        assert not peer_a.wait_for_ack(seq, timeout=0.5)

        # Malformed datagram sent to peer_b must not crash listener
        peer_b.register_handler(
            MsgType.CHAT_MSG,
            lambda pkt, _addr: (valid_received.append(pkt), valid_event.set()),
        )
        bad_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            bad_sock.sendto(b"malformed-garbage", peer_b.local_addr)
        finally:
            bad_sock.close()

        valid_seq = peer_a.send_reliable(
            Packet.from_json(MsgType.CHAT_MSG, 0, peer_a.sender_id, {"text": "still alive"}),
            peer_b.local_addr,
        )
        assert valid_event.wait(timeout=2.0)
        assert peer_a.wait_for_ack(valid_seq, timeout=2.0)
        assert len(valid_received) == 1
        assert valid_received[0].json_payload() == {"text": "still alive"}


def test_peer_table_crud_and_serialization() -> None:
    """Verify PeerTable upsert, touch, suspect, removal, and PEER_LIST serialization."""
    table = PeerTable()
    p1 = table.upsert_peer("peer0001", "127.0.0.1", 9001, display_name="Hassan", last_seen=10.0)
    assert p1.address == ("127.0.0.1", 9001)
    assert len(table) == 1
    assert "peer0001" in table

    table.upsert_peer("peer0002", "127.0.0.1", 9002, display_name="Hamza", last_seen=12.0)
    assert len(table.get_active_peers()) == 2
    assert len(table.get_active_peers(exclude_peer_id="peer0001")) == 1

    assert table.mark_suspect("peer0002")
    assert [p.peer_id for p in table.get_active_peers()] == ["peer0001"]
    assert len(table.get_active_peers(include_suspect=True)) == 2
    assert len(table.to_dict_list(exclude_peer_id="peer0001")) == 1

    assert table.touch_peer("peer0002", timestamp=20.0)
    assert len(table.get_active_peers()) == 2

    removed = table.remove_peer("peer0001")
    assert removed is not None and removed.peer_id == "peer0001"
    assert "peer0001" not in table


def test_peer_discovery_bootstrap_sync_independent_after_join() -> None:
    """Verify joining via bootstrap syncs full PEER_LIST so bootstrap is not needed afterward."""
    with (
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0001") as sock_a,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0002") as sock_b,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0003") as sock_c,
    ):
        table_a, table_b, table_c = PeerTable(), PeerTable(), PeerTable()
        c_joined = threading.Event()

        def on_c_join(info: PeerInfo) -> None:
            if len(table_c.get_active_peers()) >= 2:
                c_joined.set()

        disc_a = PeerDiscovery(sock_a, table_a, display_name="PeerA", advertise_host="127.0.0.1")
        disc_b = PeerDiscovery(
            sock_b,
            table_b,
            display_name="PeerB",
            advertise_host="127.0.0.1",
            bootstrap_addr=sock_a.local_addr,
        )
        disc_c = PeerDiscovery(
            sock_c,
            table_c,
            display_name="PeerC",
            advertise_host="127.0.0.1",
            bootstrap_addr=sock_b.local_addr,
            on_peer_joined=on_c_join,
        )

        # Peer B bootstraps via Peer A
        disc_b.discover(broadcast=False, wait_for_bootstrap=True)
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and ("peer0001" not in table_b or "peer0002" not in table_a):
            time.sleep(0.02)
        assert "peer0001" in table_b
        assert "peer0002" in table_a

        # Peer C bootstraps via Peer B and learns BOTH Peer B and Peer A
        disc_c.discover(broadcast=False, wait_for_bootstrap=True)
        assert c_joined.wait(timeout=2.0)
        assert "peer0001" in table_c
        assert "peer0002" in table_c

        # Close bootstrap Peer B; Peer C can still communicate directly with Peer A
        sock_b.close()
        got_from_c = threading.Event()
        sock_a.register_handler(MsgType.CHAT_MSG, lambda _pkt, _addr: got_from_c.set())
        peer_a_info = table_c.get_peer("peer0001")
        assert peer_a_info is not None
        seq = sock_c.send_reliable(
            Packet.from_json(MsgType.CHAT_MSG, 0, sock_c.sender_id, {"text": "direct"}),
            peer_a_info.address,
        )
        assert got_from_c.wait(timeout=2.0)
        assert sock_c.wait_for_ack(seq, timeout=2.0)


def test_peer_discovery_port_range_broadcast_without_bootstrap() -> None:
    """Verify PeerDiscovery discovers peers across a configured UDP port range."""
    with (
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0011") as sock_1,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0022") as sock_2,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0033") as sock_3,
    ):
        ports = (sock_1.port, sock_2.port, sock_3.port)
        table_1, table_2, table_3 = PeerTable(), PeerTable(), PeerTable()
        found_all = threading.Event()

        def on_3_join(_info: PeerInfo) -> None:
            if len(table_3.get_active_peers()) >= 2:
                found_all.set()

        PeerDiscovery(sock_1, table_1, display_name="P1", advertise_host="127.0.0.1", port_range=ports)
        PeerDiscovery(sock_2, table_2, display_name="P2", advertise_host="127.0.0.1", port_range=ports)
        disc_3 = PeerDiscovery(
            sock_3,
            table_3,
            display_name="P3",
            advertise_host="127.0.0.1",
            port_range=ports,
            broadcast_host="127.0.0.1",
            on_peer_joined=on_3_join,
        )

        disc_3.discover(broadcast=True)
        assert found_all.wait(timeout=2.0)
        assert {"peer0011", "peer0022"}.issubset({p.peer_id for p in table_3.get_active_peers()})


def test_four_peer_discovery_heartbeats_graceful_leave_and_crash_detection() -> None:
    """Verify 4 localhost peers discover each other, stay alive via heartbeats, and detect leave/crash."""
    with (
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0001") as sock_1,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0002") as sock_2,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0003") as sock_3,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0004") as sock_4,
    ):
        ports = (sock_1.port, sock_2.port, sock_3.port, sock_4.port)
        tables = [PeerTable(), PeerTable(), PeerTable(), PeerTable()]
        all_discovered = [threading.Event() for _ in range(4)]

        def make_join_hook(idx: int):
            def _hook(_info: PeerInfo) -> None:
                if len(tables[idx].get_active_peers()) == 3:
                    all_discovered[idx].set()

            return _hook

        discoveries = [
            PeerDiscovery(
                sock,
                tables[idx],
                display_name=f"Peer{idx + 1}",
                advertise_host="127.0.0.1",
                port_range=ports,
                broadcast_host="127.0.0.1",
                on_peer_joined=make_join_hook(idx),
            )
            for idx, sock in enumerate((sock_1, sock_2, sock_3, sock_4))
        ]

        left_events_p1: list[str] = []
        left_events_p4: list[str] = []
        p3_left_on_p1 = threading.Event()
        p2_crashed_on_p1 = threading.Event()
        p2_crashed_on_p4 = threading.Event()

        def on_p1_left(dead_id: str) -> None:
            left_events_p1.append(dead_id)
            if dead_id == "peer0003":
                p3_left_on_p1.set()
            elif dead_id == "peer0002":
                p2_crashed_on_p1.set()

        def on_p4_left(dead_id: str) -> None:
            left_events_p4.append(dead_id)
            if dead_id == "peer0002":
                p2_crashed_on_p4.set()

        monitors = [
            HeartbeatMonitor(
                sock,
                tables[idx],
                heartbeat_interval=0.05,
                peer_timeout=0.25,
                sweep_interval=0.04,
                auto_start=True,
            )
            for idx, sock in enumerate((sock_1, sock_2, sock_3, sock_4))
        ]
        try:
            monitors[0].subscribe_on_peer_left(on_p1_left)
            monitors[3].subscribe_on_peer_left(on_p4_left)

            for disc in discoveries:
                disc.discover(broadcast=True)

            for ev in all_discovered:
                assert ev.wait(timeout=2.0)

            # Let several heartbeat cycles pass; all 4 peers must remain active
            time.sleep(0.32)
            for tbl in tables:
                assert len(tbl.get_active_peers()) == 3

            # Peer 3 leaves gracefully via LEAVE (0x04)
            monitors[2].send_leave(reason="user quit", wait=True)
            monitors[2].stop()
            sock_3.close()
            assert p3_left_on_p1.wait(timeout=1.5)
            assert "peer0003" not in tables[0]

            # Peer 2 crashes abruptly without LEAVE -> heartbeat timeout triggers on_peer_left
            monitors[1].stop()
            sock_2.close()
            assert p2_crashed_on_p1.wait(timeout=2.0)
            assert p2_crashed_on_p4.wait(timeout=2.0)
            assert "peer0002" not in tables[0]
            assert "peer0002" not in tables[3]
            assert [p.peer_id for p in tables[0].get_active_peers()] == ["peer0004"]
            assert [p.peer_id for p in tables[3].get_active_peers()] == ["peer0001"]
            assert left_events_p1.count("peer0002") == 1
            assert left_events_p4.count("peer0002") == 1
        finally:
            for mon in monitors:
                mon.stop()


def test_socket_cleanup_thread_shutdown_and_immediate_rebind() -> None:
    """Verify closed sockets/monitors stop all threads and release UDP ports immediately."""
    sock = ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="clean001", ack_timeout=0.05)
    bound_port = sock.port
    table = PeerTable()
    monitor = HeartbeatMonitor(
        sock,
        table,
        heartbeat_interval=0.04,
        peer_timeout=0.2,
        sweep_interval=0.03,
        auto_start=True,
    )

    recv_thread = sock._recv_thread
    retx_thread = sock._retransmit_thread
    hb_thread = monitor._hb_thread
    sweep_thread = monitor._sweep_thread
    assert recv_thread is not None and recv_thread.is_alive()
    assert retx_thread is not None and retx_thread.is_alive()
    assert hb_thread is not None and hb_thread.is_alive()
    assert sweep_thread is not None and sweep_thread.is_alive()

    monitor.stop()
    sock.close()
    assert not recv_thread.is_alive()
    assert not retx_thread.is_alive()
    assert not hb_thread.is_alive()
    assert not sweep_thread.is_alive()
    assert sock.unacked_buffer == {}

    with pytest.raises(RuntimeError, match="closed"):
        sock.start()

    with ReliableUDPSocket(host="127.0.0.1", port=bound_port, sender_id="clean002") as rebound:
        assert rebound.port == bound_port

    with pytest.raises(OSError):
        ReliableUDPSocket(host="192.0.2.1", port=bound_port, sender_id="badbind1")


def test_four_peer_cross_module_integration_and_clean_shutdown() -> None:
    """Exercise discovery, heartbeats, ordered group chat, DM, replication, and shutdown."""
    peer_ids = ("node0001", "node0002", "node0003", "node0004")
    sockets = [
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id=pid, ack_timeout=0.06, max_retries=8)
        for pid in peer_ids
    ]
    tables = [PeerTable() for _ in peer_ids]
    registries = [ManifestRegistry() for _ in peer_ids]
    monitors = [
        HeartbeatMonitor(
            sock,
            tables[idx],
            heartbeat_interval=0.06,
            peer_timeout=0.4,
            sweep_interval=0.05,
            auto_start=True,
        )
        for idx, sock in enumerate(sockets)
    ]
    replicas = [
        ReplicaManager(sockets[idx], tables[idx], registries[idx])
        for idx in range(len(peer_ids))
    ]
    delivered_by_peer: list[list[dict]] = [[] for _ in peer_ids]
    group_done = [threading.Event() for _ in peer_ids]
    dm_for_p2 = threading.Event()

    def make_cb(idx: int):
        def _cb(msg: dict) -> None:
            delivered_by_peer[idx].append(msg)
            if not msg.get("private") and msg.get("text", msg.get("message")) == "hello baithak":
                group_done[idx].set()
            if msg.get("private") and idx == 1:
                dm_for_p2.set()

        return _cb

    chats = [
        ChatManager(sockets[idx], tables[idx], on_message_delivered=make_cb(idx))
        for idx in range(len(peer_ids))
    ]

    bootstrap_addr = sockets[0].local_addr
    discoveries = [
        PeerDiscovery(
            sockets[idx],
            tables[idx],
            display_name=f"Peer{idx + 1}",
            advertise_host="127.0.0.1",
            port_range=(),
            bootstrap_addr=bootstrap_addr,
            on_peer_joined=replicas[idx].on_peer_joined,
        )
        for idx in range(len(peer_ids))
    ]

    try:
        # Peer 1 bootstrapping to itself must safely no-op; Peers 2-4 join via Peer 1
        discoveries[0].discover(broadcast=False, wait_for_bootstrap=True)
        for disc in discoveries[1:]:
            disc.discover(broadcast=False, wait_for_bootstrap=True)

        # Complete mesh introduction among Peers 2-4 using PeerDiscovery
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if all(len(tbl.get_active_peers()) == 3 for tbl in tables):
                break
            for disc in discoveries[1:]:
                for target_port in (sockets[1].port, sockets[2].port, sockets[3].port):
                    if target_port != disc.transport.port:
                        disc.discover(
                            bootstrap_addr=("127.0.0.1", target_port),
                            broadcast=False,
                            wait_for_bootstrap=True,
                        )
            time.sleep(0.03)

        for tbl in tables:
            assert len(tbl.get_active_peers()) == 3

        report = chats[0].send_message_with_delivery("hello baithak")
        assert set(report.sent_peer_ids) == set(peer_ids[1:])
        assert report.failed_peer_ids == ()
        for idx in (1, 2, 3):
            assert group_done[idx].wait(timeout=2.0)

        chats[0].send_private_message("node0002", "dm-only-p2")
        assert dm_for_p2.wait(timeout=2.0)
        time.sleep(0.08)
        assert any(m.get("private") and m.get("text") == "dm-only-p2" for m in delivered_by_peer[1])
        assert not any(m.get("private") for m in delivered_by_peer[2])
        assert not any(m.get("private") for m in delivered_by_peer[3])

        chunks = [
            ChunkData(
                index=idx,
                data=bytes([65 + idx]) * CHUNK_SIZE,
                sha256=hashlib.sha256(bytes([65 + idx]) * CHUNK_SIZE).hexdigest(),
            )
            for idx in range(4)
        ]
        whole_bytes = b"".join(chunk.data for chunk in chunks)
        file_sha = hashlib.sha256(whole_bytes).hexdigest()
        manifest = FileManifest(
            file_id=file_sha,
            filename="integration.bin",
            file_size=len(whole_bytes),
            file_sha256=file_sha,
            total_chunks=len(chunks),
            chunk_hashes=[chunk.sha256 for chunk in chunks],
        )
        assignments = replicas[0].replicate_file(manifest, chunks)
        assert len(assignments) == 4
        assert all(len(holders) >= REPLICATION_FACTOR for holders in assignments.values())
        assert all(
            sum(pid in holders for holders in assignments.values()) < 4
            for pid in peer_ids
        )
    finally:
        threads = [
            t
            for t in (
                *(s._recv_thread for s in sockets),
                *(s._retransmit_thread for s in sockets),
                *(m._hb_thread for m in monitors),
                *(m._sweep_thread for m in monitors),
            )
            if t is not None
        ]
        for mon in monitors:
            mon.stop()
        for sock in sockets:
            sock.close()
        for t in threads:
            assert not t.is_alive()


def test_bidirectional_peer_list_converges_mesh_without_broadcast() -> None:
    """When C bootstraps via B (who knows A), A and C both discover each other."""
    with (
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0001") as sock_a,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0002") as sock_b,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0003") as sock_c,
    ):
        table_a, table_b, table_c = PeerTable(), PeerTable(), PeerTable()
        PeerDiscovery(sock_a, table_a, display_name="PeerA", advertise_host="127.0.0.1", port_range=())
        disc_b = PeerDiscovery(
            sock_b,
            table_b,
            display_name="PeerB",
            advertise_host="127.0.0.1",
            port_range=(),
            bootstrap_addr=sock_a.local_addr,
        )
        disc_c = PeerDiscovery(
            sock_c,
            table_c,
            display_name="PeerC",
            advertise_host="127.0.0.1",
            port_range=(),
            bootstrap_addr=sock_b.local_addr,
        )

        disc_b.discover(broadcast=False, wait_for_bootstrap=True)
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and ("peer0001" not in table_b or "peer0002" not in table_a):
            time.sleep(0.02)
        assert "peer0001" in table_b
        assert "peer0002" in table_a

        # Peer C only contacts Peer B; PEER_LIST triggers a direct JOIN from C to A.
        disc_c.discover(broadcast=False, wait_for_bootstrap=True)
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and (
            "peer0001" not in table_c or "peer0003" not in table_a or "peer0003" not in table_b
        ):
            time.sleep(0.02)
        assert "peer0001" in table_c
        assert "peer0002" in table_c
        assert "peer0003" in table_a
        assert "peer0003" in table_b


def test_unknown_peer_heartbeat_and_chat_trigger_self_healing_join() -> None:
    """An unknown peer sending HEARTBEAT or CHAT_MSG causes automatic bidirectional JOIN."""
    with (
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer00a1") as sock_a,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer00b2") as sock_b,
    ):
        table_a, table_b = PeerTable(), PeerTable()
        PeerDiscovery(sock_a, table_a, display_name="PeerA", advertise_host="127.0.0.1", port_range=())
        PeerDiscovery(sock_b, table_b, display_name="PeerB", advertise_host="127.0.0.1", port_range=())

        # Peer A knows B, but B does NOT know A.
        table_a.upsert_peer("peer00b2", "127.0.0.1", sock_b.port, display_name="PeerB")

        hb = Packet(msg_type=MsgType.HEARTBEAT, seq_num=0, sender_id="peer00a1", payload=b"")
        sock_a.send_unreliable(hb, sock_b.local_addr)

        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and ("peer00a1" not in table_b or "peer00b2" not in table_a):
            time.sleep(0.02)
        assert "peer00a1" in table_b
        assert "peer00b2" in table_a

    with (
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer00c3") as sock_c,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer00d4") as sock_d,
    ):
        table_c, table_d = PeerTable(), PeerTable()
        PeerDiscovery(sock_c, table_c, display_name="PeerC", advertise_host="127.0.0.1", port_range=())
        PeerDiscovery(sock_d, table_d, display_name="PeerD", advertise_host="127.0.0.1", port_range=())

        # Peer C knows D, but D does NOT know C.
        table_c.upsert_peer("peer00d4", "127.0.0.1", sock_d.port, display_name="PeerD")
        chat = Packet.from_json(MsgType.CHAT_MSG, 0, "peer00c3", {"chat_seq": 1, "message": "hey"})
        sock_c.send_reliable(chat, sock_d.local_addr)

        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and ("peer00c3" not in table_d or "peer00d4" not in table_c):
            time.sleep(0.02)
        assert "peer00c3" in table_d
        assert "peer00d4" in table_c


def test_tombstone_prevents_resurrecting_departed_peer_via_third_party_gossip() -> None:
    """Third-party PEER_LIST gossip must not immediately re-add a recently left peer."""
    sink = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sink.bind(("127.0.0.1", 0))
    dead_port = sink.getsockname()[1]
    sink.close()

    with (
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0001") as sock_a,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0002") as sock_b,
    ):
        table_a, table_b = PeerTable(), PeerTable()
        disc_a = PeerDiscovery(sock_a, table_a, display_name="PeerA", advertise_host="127.0.0.1", port_range=())
        PeerDiscovery(sock_b, table_b, display_name="PeerB", advertise_host="127.0.0.1", port_range=())

        disc_a.note_peer_left("dead0009")
        stale_list = Packet.from_json(
            MsgType.PEER_LIST,
            0,
            "peer0002",
            {
                "peers": [
                    {"peer_id": "peer0002", "display_name": "PeerB", "host": "127.0.0.1", "port": sock_b.port},
                    {"peer_id": "dead0009", "display_name": "Dead", "host": "127.0.0.1", "port": dead_port},
                ]
            },
        )
        seq = sock_b.send_reliable(stale_list, sock_a.local_addr)
        assert sock_b.wait_for_ack(seq, timeout=2.0)
        time.sleep(0.15)
        assert "peer0002" in table_a
        assert "dead0009" not in table_a


def test_gossip_peer_list_once_converges_full_mesh_without_broadcast() -> None:
    """When A knows B and B knows C, gossip from B converges A and C bidirectionally."""
    with (
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0001") as sock_a,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0002") as sock_b,
        ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="peer0003") as sock_c,
    ):
        table_a, table_b, table_c = PeerTable(), PeerTable(), PeerTable()
        PeerDiscovery(sock_a, table_a, display_name="PeerA", advertise_host="127.0.0.1", port_range=())
        disc_b = PeerDiscovery(sock_b, table_b, display_name="PeerB", advertise_host="127.0.0.1", port_range=())
        PeerDiscovery(sock_c, table_c, display_name="PeerC", advertise_host="127.0.0.1", port_range=())

        table_a.upsert_peer("peer0002", "127.0.0.1", sock_b.port, display_name="PeerB")
        table_b.upsert_peer("peer0001", "127.0.0.1", sock_a.port, display_name="PeerA")
        table_b.upsert_peer("peer0003", "127.0.0.1", sock_c.port, display_name="PeerC")
        table_c.upsert_peer("peer0002", "127.0.0.1", sock_b.port, display_name="PeerB")

        assert "peer0003" not in table_a
        assert "peer0001" not in table_c

        disc_b.gossip_peer_list_once()
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and ("peer0003" not in table_a or "peer0001" not in table_c):
            time.sleep(0.02)
        assert "peer0003" in table_a
        assert "peer0001" in table_c


def test_peer_join_sync_does_not_deadlock_recv_loop(tmp_path) -> None:
    """Syncing a seeded manifest/chunk on peer join must run off _recv_loop so ACKs flow."""
    import io
    from src.cli.app import PeerCLI

    sock_1 = ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="sync0001", ack_timeout=0.05)
    sock_2 = ReliableUDPSocket(host="127.0.0.1", port=0, sender_id="sync0002", ack_timeout=0.05)
    peer_1 = PeerCLI(
        name="Peer1",
        bootstrap=None,
        shared_dir=tmp_path / "p1",
        transport=sock_1,
        output=io.StringIO(),
    )
    peer_2 = PeerCLI(
        name="Peer2",
        bootstrap=("127.0.0.1", sock_1.port),
        shared_dir=tmp_path / "p2",
        transport=sock_2,
        output=io.StringIO(),
    )
    try:
        chunk_data = b"Z" * 1024
        chunk_sha = hashlib.sha256(chunk_data).hexdigest()
        manifest = FileManifest(
            file_id=chunk_sha,
            filename="sync.bin",
            file_size=len(chunk_data),
            file_sha256=chunk_sha,
            total_chunks=1,
            chunk_hashes=[chunk_sha],
        )
        peer_1.registry.register_manifest(manifest)
        peer_1.replicas.chunk_store[(manifest.file_id, 0)] = chunk_data
        peer_1.registry.add_chunk_holder(manifest.file_id, 0, "SYNC0001")

        # Keep broadcasts strictly on loopback/disabled ports so the test is hermetic.
        peer_1.discovery.port_range = ()
        peer_2.discovery.port_range = ()

        peer_2.discovery.discover(broadcast=False, wait_for_bootstrap=True)
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if (
                peer_2.registry.get_manifest(manifest.file_id) is not None
                and peer_2.replicas.get_chunk(manifest.file_id, 0) == chunk_data
            ):
                break
            time.sleep(0.02)

        assert peer_2.registry.get_manifest(manifest.file_id) is not None
        assert peer_2.replicas.get_chunk(manifest.file_id, 0) == chunk_data
        assert "sync0002" in peer_1.peer_table
        assert "sync0001" in peer_2.peer_table
    finally:
        peer_2.stop()
        peer_1.stop()





