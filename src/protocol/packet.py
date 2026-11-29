"""Binary packet encoder and decoder for the DBP v1 20-byte wire protocol."""

from dataclasses import dataclass
import json
import struct
from typing import Any

from src.protocol.constants import (
    HEADER_FORMAT,
    HEADER_SIZE,
    MAGIC_BYTE,
    PROTOCOL_VERSION,
    MsgType,
)


def _encode_sender_id(sender_id: str) -> bytes:
    """Encode sender_id to an exact 8-byte ASCII field (null-padded or truncated)."""
    if not isinstance(sender_id, str):
        raise ValueError("sender_id must be a string")
    return sender_id.encode("ascii", errors="replace")[:8].ljust(8, b"\x00")


@dataclass
class Packet:
    """Represents a DBP v1 wire packet with a 20-byte big-endian header."""

    msg_type: MsgType
    seq_num: int
    sender_id: str
    payload: bytes
    version: int = PROTOCOL_VERSION

    def __post_init__(self) -> None:
        try:
            self.msg_type = MsgType(self.msg_type)
        except ValueError as exc:
            raise ValueError(f"Unsupported DBP message type: {self.msg_type!r}") from exc

        if isinstance(self.seq_num, bool) or not isinstance(self.seq_num, int):
            raise ValueError("seq_num must be an integer")
        if not 0 <= self.seq_num <= 0xFFFFFFFF:
            raise ValueError(f"seq_num out of uint32 range: {self.seq_num}")

        if isinstance(self.version, bool) or not isinstance(self.version, int):
            raise ValueError("version must be an integer")
        if not 0 <= self.version <= 0xFF:
            raise ValueError(f"version out of uint8 range: {self.version}")

        if isinstance(self.payload, bytearray):
            self.payload = bytes(self.payload)
        elif not isinstance(self.payload, bytes):
            raise ValueError("payload must be bytes")

    def pack(self) -> bytes:
        """Serialize the packet into a big-endian DBP v1 binary frame."""
        if len(self.payload) > 0xFFFFFFFF:
            raise ValueError(f"payload length exceeds uint32 maximum: {len(self.payload)}")
        sender_bytes = _encode_sender_id(self.sender_id)
        header = struct.pack(
            HEADER_FORMAT,
            MAGIC_BYTE,
            self.version,
            int(self.msg_type),
            self.seq_num,
            len(self.payload),
            sender_bytes,
        )
        return header + self.payload

    @classmethod
    def unpack(cls, data: bytes) -> "Packet":
        """Parse and validate a raw DBP v1 binary datagram into a Packet."""
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise ValueError("packet data must be bytes-like")
        raw = bytes(data)
        if len(raw) < HEADER_SIZE:
            raise ValueError(
                f"Truncated DBP header: expected at least {HEADER_SIZE} bytes, got {len(raw)}"
            )

        magic, version, raw_msg_type, seq_num, payload_len, sender_raw = struct.unpack(
            HEADER_FORMAT, raw[:HEADER_SIZE]
        )

        if magic != MAGIC_BYTE:
            raise ValueError(f"Invalid magic byte: expected {MAGIC_BYTE:#04x}, got {magic:#04x}")
        if version != PROTOCOL_VERSION:
            raise ValueError(
                f"Unsupported protocol version: expected {PROTOCOL_VERSION:#04x}, got {version:#04x}"
            )

        try:
            msg_type = MsgType(raw_msg_type)
        except ValueError as exc:
            raise ValueError(f"Unknown DBP message type: {raw_msg_type:#06x}") from exc

        actual_payload_len = len(raw) - HEADER_SIZE
        if actual_payload_len != payload_len:
            raise ValueError(
                f"Payload length mismatch: header declares {payload_len} bytes, got {actual_payload_len}"
            )

        try:
            sender_id = sender_raw.rstrip(b"\x00").decode("ascii")
        except UnicodeDecodeError as exc:
            raise ValueError("Invalid non-ASCII bytes in sender_id header field") from exc

        return cls(
            msg_type=msg_type,
            seq_num=seq_num,
            sender_id=sender_id,
            payload=raw[HEADER_SIZE:],
            version=version,
        )

    @classmethod
    def from_json(
        cls,
        msg_type: MsgType,
        seq_num: int,
        sender_id: str,
        obj: Any,
        version: int = PROTOCOL_VERSION,
    ) -> "Packet":
        """Create a Packet whose payload is compact UTF-8 encoded JSON."""
        payload = json.dumps(obj, separators=(",", ":")).encode("utf-8")
        return cls(
            msg_type=msg_type,
            seq_num=seq_num,
            sender_id=sender_id,
            payload=payload,
            version=version,
        )

    def json_payload(self) -> dict[str, Any]:
        """Decode the packet payload as a JSON object (dictionary)."""
        try:
            decoded = json.loads(self.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("Packet payload is not valid UTF-8 JSON") from exc
        if not isinstance(decoded, dict):
            raise ValueError("Packet JSON payload must decode to a JSON object")
        return decoded
