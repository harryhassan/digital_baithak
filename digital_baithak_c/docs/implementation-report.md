# Digital Baithak C: implementation and test report

Date: 9 December 2026. This report covers the Windows C11 project in this folder.

## Design

Each Windows app is a UDP peer. No permanent server stores messages or files. A bootstrap peer or LAN broadcast helps discover peers; after discovery, peers exchange messages and chunks directly. The smallest assigned peer ID allocates IDs. Heartbeats detect silent exits. The compact header, type numbers, chunk format, and message sequences are in [protocol.md](protocol.md).

Group chat sends each message to all known peers. Reliable UDP ACKs and retries handle packet loss. A separate per-sender sequence lets receivers buffer reordered messages. Direct messages target one peer ID.

Files use 64 KiB chunks. Each manifest contains the file SHA-256 ID and each chunk hash. Rendezvous SHA-256 scores rank peers per chunk; a least-loaded pass assigns one replica per chunk with two peers, or two distinct replicas with three or more. A downloader requests eight chunks at a time from planned holders. If a holder fails, it searches current peers. Verified chunks are stored under `chunks`; after clean exit the peer removes its own chunk directory.

```mermaid
flowchart LR
  A[Peer A] <-->|JOIN, heartbeats, chat| B[Peer B]
  A <-->|manifest, chunk replicas| C[Peer C]
  B <-->|chat, chunk replicas| D[Peer D]
  C <-->|chunk requests and responses| D
```

## Verification

The automated Windows test suite uses local Winsock UDP sockets. It runs four peers in one process, each sharing two generated 2 MiB files. It checks 256 unique chunks, exactly two replicas per chunk, balanced storage, chunk files on disk, and no peer holding a whole file. During a separate 2 MiB download it silently stops peer 2 without sending `LEAVE`. The other peers detect the missing heartbeats, the download completes from multiple providers, the output bytes and hash match, and the three remaining peers restore two replicas per chunk.

The two-peer file test shares eight chunks between two peers, verifies one balanced replica per chunk, downloads the file, and checks its SHA-256. The discovery test starts two unassigned peers together, then checks that both receive different IDs and see each other. Chat tests cover automatic ID assignment, two-way group and direct messages, join and leave notifications, late-join baselines, reordered sequence delivery, and duplicate suppression. Protocol and storage unit tests cover packet encoding, malformed input, SHA-256, chunk splitting, and file assembly.

Commands used with CMake 4.4.4 and Zig C compiler 0.17.1 on Windows:

```powershell
cmake --build build-zig --clean-first
ctest --test-dir build-zig --output-on-failure --timeout 180 --repeat until-fail:2
```

Latest run passed all six tests. Test runtimes vary with UDP scheduling; chart shows that run’s per-test durations.

| Test | What it covers | Latest observed run |
| --- | --- | ---: |
| `protocol` | Header encode/decode and validation | 0.05 s |
| `storage` | Hashing, splitting, assembly | 0.05 s |
| `network` | Membership, two-way group/DM, late join and ordering | 1.31 s |
| `discovery` | Simultaneous unassigned peers, stable ID assignment and duplicate JOINs | 0.70 s |
| `two_peer_file` | Two peers, single replica per chunk, download and hash check | 1.12 s |
| `transfer` | Four peers, eight 2 MiB files, crash recovery and redistribution | 12.38 s |

One direct crash-recovery run completed a 2 MiB output in 3.80 s using two providers. This includes local chunks and network retrieval; it is end-to-end completion time, not raw network throughput. The full transfer test also includes heartbeat expiry and replica redistribution.

![Windows test runtimes](results.svg)

## Limits and next demo

Tests use loopback UDP on one Windows machine. They prove multiple peer processes/instances in one host, not separate computers across a physical LAN. No packet-loss injector or live screen recording was used. Before presenting, run four copies on separate LAN devices and record the group chat, shared files, and one device exiting mid-download.

The compact design caps a session at 255 peers. Because one `FILE_ANNOUNCE` carries the full chunk-hash list in one datagram, practical file size is about 58 MiB. Networking is LAN-only and unencrypted. There is no NAT traversal, congestion control, or protection against malicious peers.

## Run

See [README.md](../README.md) for Windows build commands, LAN startup examples, firewall requirements, UI actions, and test commands.
