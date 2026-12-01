"""Tests for DBP v1 protocol constants, packet codec, reliable UDP ARQ, and peer discovery."""

import socket
import struct
import threading

import pytest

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

