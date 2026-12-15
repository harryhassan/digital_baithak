# Digital Baithak Protocol (DBP) v1 Specification

**Status:** Application-layer interoperability specification  
**Transport:** UDP datagrams  
**Header version:** `0x01`

This document defines the DBP v1 wire format and payloads. Multi-byte fields in
the header and binary chunk envelope use network byte order (big-endian). JSON
payloads are UTF-8. Binary chunk payloads are never JSON or base64 encoded.

## 1. Datagram format

Each UDP payload is one DBP packet:

```text
  0                   1                   2                   3
  0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
 +-----------------+-----------------+-------------------------------+
 | magic (8)       | version (8)     | msg_type (16)                  |
 +-----------------+-----------------+-------------------------------+
 | seq_num (32)                                                      |
 +-------------------------------------------------------------------+
 | payload_len (32)                                                  |
 +-------------------------------------------------------------------+
 | sender_id (32 bits, ASCII)                                        |
 +-------------------------------------------------------------------+
 | sender_id (remaining 32 bits, ASCII)                              |
 +-------------------------------------------------------------------+
 | payload (payload_len octets; omitted when payload_len is zero)    |
 +-------------------------------------------------------------------+
```

The diagram's rows are 32 bits wide. The format is Python `struct` format
`!BBHII8s`, exactly 20 header bytes:

| Offset | Field | Width | Wire representation and rule |
| ---: | --- | ---: | --- |
| 0 | `magic` | 8 bits (1 byte) | Constant `0xDB`. |
| 1 | `version` | 8 bits (1 byte) | Constant `0x01`. |
| 2 | `msg_type` | 16 bits (2 bytes) | Unsigned integer from the message table below. |
| 4 | `seq_num` | 32 bits (4 bytes) | Unsigned sender sequence number; wraps modulo 2^32. |
| 8 | `payload_len` | 32 bits (4 bytes) | Exact number of payload octets following the header. |
| 12 | `sender_id` | 64 bits (8 bytes) | ASCII peer identifier, encoded to 8 bytes by the rule below. |

`!` specifies network (big-endian) byte order with standard sizes and no
alignment padding. A datagram must contain at least 20 bytes, and its actual
length must equal `20 + payload_len`. Reject unknown message types, wrong magic
or version, malformed sender identifiers, truncated headers, and inconsistent
payload lengths before dispatch. Do not accept a payload larger than the
configured datagram limit.

### 1.1 Peer identifier encoding

Canonical peer identifiers are exactly eight ASCII hexadecimal characters
(`0`–`9`, `A`–`F`); comparisons are case-insensitive after canonicalizing to
uppercase. Encode a string identifier as
`sender_id.encode("ascii")[:8].ljust(8, b"\\0")`, matching the packet codec's
fixed-width field. Decode by removing trailing NUL bytes, then require 1–8
ASCII hexadecimal characters. New peers must send the canonical eight-character
form; padding/truncation exists for fixed-width codec compatibility and must
not be used to distinguish identities. The JSON `peer_id` and header
`sender_id` must identify the same peer.

### 1.2 Size limits and timing constants

`MAX_UDP_PAYLOAD = 60000` limits the complete DBP datagram carried as the UDP
payload, including the DBP header. Therefore `payload_len <= 59,980` bytes for
an unfragmented DBP packet. Chunk storage units are 65,536 bytes and must be
fragmented at the DBP application layer as specified in §5.3; IP fragmentation
is not part of this protocol.

| Constant | Value | Meaning |
| --- | ---: | --- |
| `MAX_UDP_PAYLOAD` | 60,000 bytes | Maximum complete DBP datagram. |
| `CHUNK_SIZE` | 65,536 bytes | Storage chunk size; only a final file chunk may be shorter. |
| `REPLICATION_FACTOR` | 2 | Target minimum distinct peers holding each chunk. |
| `HEARTBEAT_INTERVAL` | 2.0 s | Interval between heartbeat transmissions. |
| `PEER_TIMEOUT` | 6.0 s | Silence after which a peer is considered timed out. |
| `ACK_TIMEOUT` | 0.25 s | Wait before retransmitting an unacknowledged reliable packet. |
| `MAX_RETRIES` | 8 | Maximum retransmissions after the initial send. |

## 2. Message type registry

`seq_num` is allocated monotonically per sending peer for every new non-ACK DBP
packet, including packets that are not retransmitted. ACK packets are the
exception: their sequence number echoes the sequence being acknowledged. A
retransmission repeats the original packet byte-for-byte with the same sequence
number. A receiver deduplicates using `(sender_id, seq_num, msg_type)` and must
ACK a duplicate reliable packet again without applying its operation twice.
Sequence comparisons use unsigned 32-bit serial arithmetic. A sender must not
have two outstanding packets with the same sequence number to the same
receiver.

| Value | Name | Payload encoding | Purpose |
| ---: | --- | --- | --- |
| `0x01` | `JOIN` | JSON | Announce peer identity and UDP endpoint. |
| `0x02` | `PEER_LIST` | JSON | Return known active peer endpoints. |
| `0x03` | `HEARTBEAT` | Empty | Refresh liveness. |
| `0x04` | `LEAVE` | JSON | Gracefully announce departure. |
| `0x05` | `CHAT_MSG` | JSON | Reliable group chat text. |
| `0x06` | `ACK` | Empty | Acknowledge a reliable packet. |
| `0x07` | `FILE_ANNOUNCE` | JSON | Announce file metadata and chunk hashes. |
| `0x08` | `CHUNK_STORE` | Binary envelope + bytes | Send a chunk or chunk fragment to a replica. |
| `0x09` | `CHUNK_REQUEST` | JSON | Request a chunk from a holder. |
| `0x0A` | `CHUNK_DATA` | Binary envelope + bytes | Return a chunk or chunk fragment to a requester. |
| `0x0B` | `PRIVATE_MSG` | JSON | Reliable one-to-one chat text. |
| `0x0C` | `TRANSFER_STATUS` | JSON | Best-effort upload progress/status notification to active peers. |

All message types except `ACK`, `HEARTBEAT`, and `TRANSFER_STATUS` are reliable and require a
message-level ACK. `LEAVE` is reliable when possible but recipients must also
expire peers using heartbeats if it is lost. `ACK` and `HEARTBEAT` are never
ACKed. The receiver sends an `ACK` after validating and accepting a reliable
packet (including a valid duplicate). The ACK header's `seq_num` is copied from
the packet being acknowledged; its `sender_id` is the acknowledging peer. The
ACK payload is zero bytes. Match an ACK against both the acknowledging peer and
the outstanding sequence number.

`TRANSFER_STATUS` is a best-effort JSON event with `transfer_id`, `filename`,
`direction` (`upload`), `state` (`uploading`, `retrying`, `completed`, or
`failed`), `completed_bytes`, and `total_bytes`. It is sent to currently active
peers while an upload runs. It is informational and never affects replica
placement or file validity; peers that miss an event see the next progress
update or the final status.

## 3. JSON encoding and schemas

JSON messages are UTF-8 JSON objects with no duplicate keys. Senders should use
compact JSON; receivers must accept insignificant JSON whitespace. Object keys
and value types below define the required schema; unknown keys are ignored for forward
compatibility, while missing required keys or values of the wrong type make the
message invalid. Integers are non-negative JSON integers (not booleans), and
strings are Unicode scalar text encoded as UTF-8. JSON `payload_len` counts the
encoded UTF-8 bytes, not characters. Do not send a byte-order mark.

| Message | Required JSON object |
| --- | --- |
| `JOIN` | `{"peer_id":"A1B2C3D4","display_name":"Hamza","host":"192.0.2.10","port":9001}`. `peer_id` is 8 hex characters and equals header sender ID; `display_name` is non-empty; `host` is an IP address literal; `port` is 1–65535. |
| `PEER_LIST` | `{"peers":[{"peer_id":"A1B2C3D4","display_name":"Hamza","host":"192.0.2.10","port":9001}]}`. `peers` may be empty; each entry has the same constraints as a JOIN identity/endpoint. |
| `HEARTBEAT` | No payload; `payload_len` is 0. |
| `LEAVE` | `{"reason":"shutdown"}`. `reason` is a non-empty string; a receiver removes the sender from active membership. |
| `CHAT_MSG` | `{"text":"Hello, everyone."}`. `text` is a non-empty string. The header sequence number is also the chat order number for this sender. |
| `ACK` | No payload; `payload_len` is 0. Header sequence number acknowledges the corresponding reliable packet as described in §2. |
| `FILE_ANNOUNCE` | `{"file_id":"<64 lowercase hex>","name":"report.pdf","size":100000,"chunk_size":65536,"chunk_count":2,"file_sha256":"<64 lowercase hex>","chunk_sha256":["<64 lowercase hex>","<64 lowercase hex>"]}`. See §4. |
| `CHUNK_STORE` | Binary only; see §5. |
| `CHUNK_REQUEST` | `{"transfer_id":"<32 lowercase hex>","file_id":"<64 lowercase hex>","chunk_index":0,"chunk_sha256":"<64 lowercase hex>"}`. See §6. |
| `CHUNK_DATA` | Binary only; see §5. |
| `PRIVATE_MSG` | `{"to_peer_id":"A1B2C3D4","text":"Can you review this?"}`. Destination is an 8-character hex peer ID; `text` is non-empty. Header sender identifies the origin. |

For endpoints, `host` is the numeric address at which the peer accepts UDP
traffic; it is not a DNS name. Ports are unsigned decimal values in range
1–65535. Text is transported as supplied; DBP v1 provides neither encryption
nor authentication.

## 4. File manifest

`FILE_ANNOUNCE` carries a complete immutable file manifest. `file_id` equals
`file_sha256`: the lowercase hexadecimal SHA-256 digest of the entire file
(64 hex characters). `size` is the byte length. `chunk_size` must equal
`CHUNK_SIZE` (65,536). `chunk_count` must equal `ceil(size / chunk_size)` for a
non-empty file; the final chunk has `size - chunk_size * (chunk_count - 1)`
bytes. `chunk_sha256` contains exactly `chunk_count` lowercase 64-hex SHA-256
digests, in zero-based chunk order, each computed over the exact chunk bytes.
An empty file has `chunk_count: 0` and an empty hash array. The header sender is
the announcing peer; current replica holders are learned from peer/storage
state and are not asserted by this announcement schema.

The receiver validates the count, size, and digest syntax before storing the
manifest. Re-announcing the same `file_id` and identical content is idempotent;
conflicting metadata for an existing `file_id` is rejected.

## 5. Binary chunk payloads

`CHUNK_STORE` and `CHUNK_DATA` use the same binary payload envelope, followed
immediately by the fragment's raw bytes. All integers are unsigned big-endian.
The envelope is exactly 100 bytes:

| Offset in payload | Field | Width | Rule |
| ---: | --- | ---: | --- |
| 0 | `file_id` | 32 bytes | Raw SHA-256 digest bytes of the complete file. |
| 32 | `chunk_index` | 4 bytes | Zero-based chunk index. |
| 36 | `chunk_sha256` | 32 bytes | Raw SHA-256 digest bytes of the complete chunk. |
| 68 | `total_chunk_length` | 4 bytes | Complete chunk byte length, 1–65,536 (last file chunk can be shorter). |
| 72 | `transfer_id` | 16 bytes | Opaque random identifier, identical across fragments of one transfer. |
| 88 | `fragment_index` | 2 bytes | Zero-based index, less than `fragment_count`. |
| 90 | `fragment_count` | 2 bytes | Total fragment count; at least 1. |
| 92 | `fragment_offset` | 4 bytes | Byte offset in the complete chunk. |
| 96 | `fragment_length` | 4 bytes | Number of following data bytes; must be non-zero. |
| 100 | `fragment_data` | `fragment_length` bytes | Raw contiguous chunk bytes. |

The DBP header `payload_len` equals `100 + fragment_length`. With the 20-byte
DBP header and 60,000-byte maximum datagram, a fragment carries at most 59,880
data bytes. Send one fragment when the chunk fits; otherwise split into
contiguous fragments of at most 59,880 bytes. For a full 65,536-byte chunk,
fragment 0 has offset 0 and length 59,880; fragment 1 has offset 59,880 and
length 5,656; both have `fragment_count=2`. Indices start at zero, fragments
must cover `[0, total_chunk_length)` exactly once with no gaps or overlap, and
each datagram must respect the maximum. Implementations may send smaller
fragments but must not exceed this maximum.

`file_id`, `chunk_sha256`, `transfer_id`, `fragment_index`, and
`fragment_count` must match across all fragments in one reassembly. Reassembly
is keyed by `(sender_id, transfer_id, file_id, chunk_index)` and must be
resource-bounded and expire incomplete state. A receiver may ACK each valid
fragment datagram independently. Ignore duplicate fragment bytes; reject
conflicting duplicates or inconsistent envelopes. Once complete, verify the
reassembled length and SHA-256 against the envelope and manifest before
accepting or advertising the chunk. `CHUNK_STORE` stores a verified replica;
`CHUNK_DATA` is the response to a request and does not itself change replica
ownership.

## 6. Chunk request and response

The `CHUNK_REQUEST` JSON schema is exact:

```json
{
  "transfer_id": "0123456789abcdef0123456789abcdef",
  "file_id": "64 lowercase hexadecimal characters",
  "chunk_index": 0,
  "chunk_sha256": "64 lowercase hexadecimal characters"
}
```

`transfer_id` is 16 random bytes rendered as 32 lowercase hex characters and
is scoped to the requesting peer's transfer. `chunk_index` is zero-based. A
holder must verify that it owns the requested chunk and that its digest matches
the manifest. For each request it returns one or more `CHUNK_DATA` packets
containing the matching transfer ID, file and chunk identity, total length,
fragment indexes/count, offsets, and bytes. A missing chunk is not answered
with fabricated data; the requester may time out and try another advertised
holder. Each `CHUNK_DATA` packet is independently ACKed under §2.

## 7. Reliability, ordering, and validation

Reliable messages use stop-and-wait ACK tracking per destination and sequence
number. On timeout, resend the identical packet after `ACK_TIMEOUT`; perform at
most `MAX_RETRIES` retransmissions after the original transmission. After
exhaustion, report delivery failure to the calling subsystem. A packet is
acknowledged only after its header and message-specific payload have passed
validation and the operation has been accepted or safely recognized as a
duplicate. `ACK` packets do not trigger ACKs.

For group chat, receivers deliver `CHAT_MSG` packets in increasing sender
sequence order. Buffer later messages until gaps arrive; retransmission and
duplicate suppression ensure exactly-once application delivery within a live
session. Sequence order is per sender; DBP v1 does not promise a total order
across different senders. `PRIVATE_MSG` is delivered only to `to_peer_id` and
is not a group broadcast. Neither message type implies encryption.

Malformed packets are dropped before application dispatch. In particular,
validate actual datagram size, declared length, known message type, ID encoding,
JSON object shape and value bounds, binary envelope arithmetic, fragment
bounds, and configured memory limits. Never allocate based only on an
unvalidated `payload_len` or `total_chunk_length`.

## 8. Exchange sequences

### 8.1 Peer join and peer list

```mermaid
sequenceDiagram
    participant N as New peer
    participant P as Existing peer / bootstrap
    N->>P: JOIN {peer_id, display_name, host, port}
    P-->>N: ACK (JOIN seq_num)
    P->>N: PEER_LIST {peers:[...]}
    N-->>P: ACK (PEER_LIST seq_num)
    Note over N,P: JOIN may be broadcast to LAN peers or unicast to bootstrap.
```

The joining peer begins heartbeats after receiving or establishing membership.
The response is a snapshot; later membership changes are communicated by
subsequent join/leave/heartbeat processing.

### 8.2 Group chat and private message

```mermaid
sequenceDiagram
    participant A as Sender
    participant B as Group peer
    participant C as Addressed peer
    A->>B: CHAT_MSG {text}, seq n
    B-->>A: ACK (seq n)
    Note over B: Buffer or deliver by A's per-sender sequence order
    A->>C: PRIVATE_MSG {to_peer_id, text}, seq m
    C-->>A: ACK (seq m)
    Note over C: Deliver only when to_peer_id matches C
```

The sender transmits a group chat packet to each active peer. Each recipient
ACKs independently; a missing ACK causes retransmission to that recipient only.

### 8.3 File announcement and replica storage

```mermaid
sequenceDiagram
    participant O as File owner
    participant R as Selected replica peer
    O->>R: FILE_ANNOUNCE {manifest}
    R-->>O: ACK (FILE_ANNOUNCE seq)
    O->>R: CHUNK_STORE envelope + fragment(s)
    R-->>O: ACK (each CHUNK_STORE seq)
    Note over R: Reassemble, verify chunk SHA-256, then store and advertise
```

The owner sends only chunks assigned to the replica. A replica reports
ownership after complete reassembly, digest verification, and successful local
storage. Placement targets at least two distinct peers per chunk when enough
peers are available; this policy does not change packet framing.

### 8.4 Multi-source chunk fetch

```mermaid
sequenceDiagram
    participant D as Downloader
    participant S1 as Chunk holder 1
    participant S2 as Chunk holder 2
    D->>S1: CHUNK_REQUEST {transfer_id, file_id, chunk_index, hash}
    D->>S2: CHUNK_REQUEST {another chunk identity}
    S1-->>D: ACK (request seq)
    S2-->>D: ACK (request seq)
    S1->>D: CHUNK_DATA envelope + fragment(s)
    D-->>S1: ACK (each data seq)
    S2->>D: CHUNK_DATA envelope + fragment(s)
    D-->>S2: ACK (each data seq)
    Note over D: Reassemble and hash-check each chunk; retry missing work at another holder
```

Different chunks are requested concurrently from distinct holders when at least
two are available. A 65,536-byte chunk requires at least two DBP data packets
under the 60,000-byte datagram ceiling (see §5); transport retransmission is
per fragment packet. After all chunks pass their manifest hashes, concatenate
in ascending `chunk_index` order and verify the complete file size and
`file_sha256` before reporting success.

## 9. Constants and compatibility

The canonical values are defined by `src/protocol/constants.py`:

```text
MAGIC_BYTE        = 0xDB
PROTOCOL_VERSION  = 0x01
HEADER_FORMAT     = !BBHII8s
HEADER_SIZE       = 20
MAX_UDP_PAYLOAD   = 60000
CHUNK_SIZE        = 65536
REPLICATION_FACTOR= 2
HEARTBEAT_INTERVAL= 2.0 seconds
PEER_TIMEOUT      = 6.0 seconds
ACK_TIMEOUT       = 0.25 seconds
MAX_RETRIES       = 8
```

Implementations that do not recognize version `0x01` or a registered message
type must drop the packet without interpreting it as another protocol. Changes
to header layout, message identifiers, JSON schemas, or binary envelope require
a new protocol version or an explicitly negotiated extension.
