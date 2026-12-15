"""DBP v1 (Digital Baithak Protocol) wire constants and message type definitions."""

from enum import IntEnum

MAGIC_BYTE: int = 0xDB
PROTOCOL_VERSION: int = 0x01
HEADER_FORMAT: str = "!BBHII8s"
HEADER_SIZE: int = 20

MAX_UDP_PAYLOAD: int = 60000
# Keep chunk fragments below common LAN MTUs so a lost IP fragment does not
# discard an entire 60 KB UDP datagram. This value includes the DBP header.
MAX_UDP_DATAGRAM_SIZE: int = 1200
CHUNK_SIZE: int = 65536  # 64 KB
REPLICATION_FACTOR: int = 2

HEARTBEAT_INTERVAL: float = 2.0
PEER_TIMEOUT: float = 6.0
ACK_TIMEOUT: float = 0.25
MAX_RETRIES: int = 8


class MsgType(IntEnum):
    """2-byte unsigned message type identifiers for DBP v1 packets."""

    JOIN = 0x01
    PEER_LIST = 0x02
    HEARTBEAT = 0x03
    LEAVE = 0x04
    CHAT_MSG = 0x05
    ACK = 0x06
    FILE_ANNOUNCE = 0x07
    CHUNK_STORE = 0x08
    CHUNK_REQUEST = 0x09
    CHUNK_DATA = 0x0A
    PRIVATE_MSG = 0x0B
    TRANSFER_STATUS = 0x0C
