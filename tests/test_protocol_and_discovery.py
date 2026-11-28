"""Tests for DBP v1 protocol constants, packet codec, and peer discovery."""

import struct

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
