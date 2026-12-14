# Digital Baithak C: implementation and test report

Date: 14 December 2026. This report covers the Windows C11 project in this folder.

## Design

Each Windows app is a UDP peer. No permanent server stores messages or files. A bootstrap peer or LAN broadcast helps discover peers; after discovery, peers exchange messages and chunks directly. The smallest assigned peer ID allocates IDs. Heartbeats detect silent exits. The compact header, type numbers, chunk format, and message sequences are in [protocol.md](protocol.md).

Group chat sends each message to all known peers. Reliable UDP ACKs and retries handle packet loss. A separate per-sender sequence lets receivers buffer reordered messages. Direct messages target one peer ID.

Files use 64 KiB chunks. Each manifest contains the file SHA-256 ID and each chunk hash. Rendezvous SHA-256 scores rank peers per chunk; a least-loaded pass assigns one balanced holder with two peers, or two distinct holders with three or more. A downloader requests eight chunks at a time from planned holders. If a holder fails, it searches current peers. Verified chunks are stored under `chunks`; after clean exit the peer removes its own chunk directory.

```mermaid
flowchart LR
  A[Peer A] <-->|JOIN, heartbeats, chat| B[Peer B]
  A <-->|manifest, chunk replicas| C[Peer C]
  B <-->|chat, chunk replicas| D[Peer D]
  C <-->|chunk requests and responses| D
```

## Verification

The Windows test suite uses local Winsock UDP sockets. Its two-peer test shares and downloads an eight-chunk file, verifies one balanced copy per chunk, and checks the final SHA-256. Its four-peer test shares eight generated 2 MiB files, checks 256 unique chunks and two replicas per chunk, then removes one peer during a download and verifies recovery, output bytes, and hash.

The discovery test starts two unassigned peers together, then checks that both receive different IDs and see each other. Chat tests cover automatic ID assignment, group and direct messages, join and leave notifications, late-join baselines, reordered sequence delivery, and duplicate suppression. Protocol and storage unit tests cover packet encoding, malformed input, SHA-256, chunk splitting, and file assembly.

Commands used with CMake 4.4.4 and Zig C compiler 0.17.1 on Windows:

```powershell
cmake --build build-zig --clean-first
ctest --test-dir build-zig --output-on-failure --timeout 180 --repeat until-fail:2
```

The latest Windows run passed all six tests. Test runtimes vary with UDP scheduling.

| Test | Coverage | Latest run |
| --- | --- | ---: |
| `protocol` | Packet encoding, decoding, validation, and SHA-256 | 0.09 s |
| `storage` | Chunk splitting, hashing, and assembly | 0.08 s |
| `network` | Membership, two-way group and private chat, ordering | 1.35 s |
| `discovery` | Simultaneous peer startup and ID assignment | 0.70 s |
| `two_peer_file` | Two-peer share, balanced chunks, download and hash | 1.16 s |
| `transfer` | Four peers, replicated chunks, crash recovery | 13.38 s |

| Test | What it covers | Latest observed run |
| --- | --- | ---: |
Test runtimes vary with UDP scheduling. The tests validate multiple peers on one Windows host; they do not measure raw LAN throughput.

## Limits and next demo

Tests use loopback UDP on one Windows machine. They prove multiple peer processes/instances in one host, not separate computers across a physical LAN. No packet-loss injector or live screen recording was used. Before presenting, run four copies on separate LAN devices and record the group chat, shared files, and one device exiting mid-download.

The compact design caps a session at 255 peers. Because one `FILE_ANNOUNCE` carries the full chunk-hash list in one datagram, practical file size is about 58 MiB. Networking is LAN-only and unencrypted. There is no NAT traversal, congestion control, or protection against malicious peers.

## Run

See [README.md](../README.md) for Windows build commands, LAN startup examples, firewall requirements, UI actions, and test commands.
