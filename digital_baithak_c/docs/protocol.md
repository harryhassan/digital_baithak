# Digital Baithak C wire protocol

All packets use UDP. Integers use network byte order (big-endian). The C program has its own compact wire format; it does not use the 20-byte Python protocol header described in the repository root README.

## Header

Every datagram starts with this 8-byte header:

| Offset | Size | Field | Meaning |
| ---: | ---: | --- | --- |
| 0 | 1 byte | Magic | `0xDB` |
| 1 | 1 byte | Version | `0x01` |
| 2 | 1 byte | Message type | Values below |
| 3 | 1 byte | Sender ID | Numeric peer ID; `0x00` means unassigned |
| 4 | 2 bytes | Sequence | Per-transport sequence, wraps from `65535` to `1` |
| 6 | 2 bytes | Payload length | Number of payload bytes |

The maximum datagram is 60,000 bytes. The receiver rejects a bad magic, version, type, or payload length. IDs `0x01` through `0xFF` identify up to 255 peers, including this peer.

## Message types

Text payloads use UTF-8 JSON. `ACK` has no payload and repeats the sequence number of the acknowledged packet.

| Type | Name | Payload / action |
| ---: | --- | --- |
| `0x01` | `JOIN` | `{peer_id, display_name, host, port}`; advertises a peer, or requests an ID with `peer_id: "00"` |
| `0x02` | `PEER_LIST` | `{peers:[{peer_id, display_name, host, port}, ...]}` |
| `0x03` | `HEARTBEAT` | Empty; refreshes a peer lease |
| `0x04` | `LEAVE` | Empty or a short shutdown reason |
| `0x05` | `CHAT_MSG` | `{chat_seq, message}`; group message with per-sender order |
| `0x06` | `ACK` | Empty; header sequence acknowledges a received reliable packet |
| `0x07` | `FILE_ANNOUNCE` | `{file_id, name, size, chunk_size, chunk_count, file_sha256, chunk_sha256:[...]}` |
| `0x08` | `CHUNK_STORE` | Binary fragment; stores a replica locally |
| `0x09` | `CHUNK_REQUEST` | `{transfer_id, file_id, chunk_index, chunk_sha256}` |
| `0x0A` | `CHUNK_DATA` | Binary fragment returned to a downloader |
| `0x0B` | `PRIVATE_MSG` | `{to_peer_id, text}`; direct message |
| `0x0C` | `ID_ASSIGN` | `{peer_id}`; assigns a free nonzero ID |
| `0x0D` | `CHAT_SYNC` | `{chat_seq, request}`; exchanges each sender’s baseline in both directions (`request: 1` asks for the other baseline; `request: 0` is the reply) |

## Reliable UDP

Reliable messages are retained until an `ACK` arrives. The sender retransmits after 250 ms, up to eight retries. The receiver calls registered handlers, remembers accepted `(sender ID, sequence, source address)` tuples, and then sends an ACK. A duplicate accepted packet is ACKed again without running handlers twice. Heartbeats and peer-search fallback requests are best-effort.

Transport sequence numbers identify packets. `chat_seq` independently orders group messages from one sender. A peer buffers out-of-order group messages until the missing sequence arrives. During a join, peers exchange `CHAT_SYNC` baselines so the new peer starts at the current stream position instead of waiting for history it never received.

## Chunk fragment

`CHUNK_STORE` and `CHUNK_DATA` use a 100-byte binary prefix followed by data:

| Offset | Size | Field |
| ---: | ---: | --- |
| 0 | 32 | File SHA-256 bytes |
| 32 | 4 | Chunk index |
| 36 | 32 | Chunk SHA-256 bytes |
| 68 | 4 | Total chunk length |
| 72 | 16 | Transfer ID |
| 88 | 2 | Fragment index |
| 90 | 2 | Fragment count |
| 92 | 4 | Byte offset in chunk |
| 96 | 4 | Fragment data length |
| 100 | Variable | Fragment bytes |

The chunk size is 65,536 bytes. Each fragment carries at most 59,892 data bytes, so a full chunk uses two UDP datagrams. Receivers assemble by byte offset, reject invalid or conflicting ranges, verify the chunk SHA-256, and write verified bytes to the local `chunks` directory.

## Operation flows

### Join

1. A new peer sends `JOIN` with ID `00` to a bootstrap peer or each active IPv4 subnet broadcast on ports `9001`–`9010`. It also probes hosts on small local subnets twice to handle Wi-Fi networks that drop broadcasts.
2. The peer with the lowest assigned ID coordinates ID allocation, sends `ID_ASSIGN`, then sends a `PEER_LIST`.
3. Peers exchange `JOIN` information so each peer learns direct UDP endpoints. The new peer advertises its assigned ID.
4. Existing peers send `CHAT_SYNC` baselines and file manifests to the new peer. Periodic heartbeats refresh leases; peers expire after six seconds without one.

### Group chat

1. The sender increments its group `chat_seq` and sends `CHAT_MSG` to every known peer.
2. Each receiver buffers messages by sender and sequence, then delivers only the next expected message.
3. Reliable packet ACK and retry handles packet loss; sequence buffering handles arrival order.

### Share a file

1. Read file in 64 KiB chunks. Calculate each chunk SHA-256 and the whole-file SHA-256. The whole-file hash is the file ID.
2. Send `FILE_ANNOUNCE` to peers.
3. Rank peers for every chunk by `SHA256(file ID : chunk index : peer ID)`. A load-balancing pass assigns one replica per chunk with two peers, or two distinct replicas with three or more.
4. Send each assigned replica with reliable `CHUNK_STORE` fragments. Keep only chunks assigned to this peer in its local chunk directory.

Sharing requires one other online peer. With two peers, placement uses one balanced replica per chunk so both peers hold only part of the file. With three or more peers, placement uses two replicas on distinct peers for crash recovery.

### Download and recovery

1. Send `CHUNK_REQUEST` to each planned holder for up to eight chunks at a time.
2. Assemble returned `CHUNK_DATA` fragments. Verify every chunk hash.
3. If planned replicas do not answer, request those chunks from current peers; only peers holding a verified local chunk respond.
4. Store verified chunks locally, assemble the destination file in order, then verify its whole-file SHA-256.
5. On membership changes, a background rebalance sends chunks to new placements. A peer deletes a moved chunk only after the new placements ACK it.

## Current limits

- Local LAN only. No relay server, NAT traversal, or internet-wide connectivity.
- Peer IDs are one byte, so one session can track at most 255 peers.
- `FILE_ANNOUNCE` carries all chunk hashes in one datagram. This limits practical file size to about 58 MiB, even though the internal chunk count constant allows more. The assignment’s 2 MiB test files fit comfortably.
- No encryption, authentication, congestion control, or hostile-peer protection.
