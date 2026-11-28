# Digital Baithak — 4+1 Architectural View

**Status:** Proposed architecture for the DBP v1 project. The module names and responsibilities below describe the intended design; the repository currently contains package scaffolding, and implementation details may be refined as modules are built.

## Purpose and scope

Digital Baithak is a Python 3.11+ application for serverless LAN group chat and distributed file sharing. Each running peer is both a client and a server. Peers communicate over UDP using the Digital Baithak Protocol (DBP v1); there is no always-on central chat server or central file store. A bootstrap peer may help a newcomer find the swarm, but it is not a coordinator required for normal operation.

This document uses Kruchten's 4+1 view model to describe the system's logical structure, concurrency, code organization, deployment, and representative scenarios. The protocol and project constraints are taken from the repository README and the team's member guide.

## Architectural constraints

- Runtime: Python 3.11+ and the standard library. `pytest` is used for tests; `matplotlib` is reserved for benchmark scripts.
- Network: UDP datagrams using the fixed 20-byte big-endian header `!BBHII8s`, magic `0xDB`, version `0x01`, and message types `JOIN` through `PRIVATE_MSG` (`0x01`–`0x0B`).
- Reliability: application-level acknowledgements, retransmission, sequence numbers, and duplicate suppression are implemented above UDP. Congestion control is outside the project scope.
- Membership: LAN broadcast and optional bootstrap discovery; heartbeats detect peers that leave or stop responding.
- Chat: messages from each sender are delivered in that sender's FIFO sequence without duplicates. No total ordering between different senders is promised.
- Storage: files are split into 65,536-byte chunks, checked with SHA-256, replicated with factor `R >= 2` on distinct peers, and striped so one peer does not retain every chunk of a file.
- Transfer: downloads can request chunks concurrently from multiple peers, verify chunks and the reassembled file, and retry work assigned to a peer that leaves.

> **Datagram sizing note:** a 65,536-byte storage chunk is larger than the configured 60,000-byte maximum UDP payload. A chunk is a storage unit, not necessarily one datagram. The transfer/protocol implementation must define bounded application-level fragmentation and reassembly (including transfer and fragment identity) before sending chunk bytes. Each completed chunk must be hash-verified after reassembly. IP fragmentation should not be relied on as the application transfer design.

## 1. Logical view

The logical view groups the application into five cooperating subsystems. Every peer runs the same subsystems and owns its local socket, peer table, manifest view, and chunk files.

| Subsystem | Main responsibilities | Key data / message types |
| --- | --- | --- |
| **Protocol** | Encode and validate DBP packets; own UDP receive/send dispatch; ACK, retransmit, and suppress duplicates. | `Packet`, `ReliableUDPSocket`; header `!BBHII8s`; `ACK`, `CHUNK_*`, and other `MsgType` values. |
| **Membership** | Discover peers, exchange peer lists, record last-seen times, and report graceful or timed-out departures. | `PeerTable`, `PeerDiscovery`, `HeartbeatMonitor`; `JOIN`, `PEER_LIST`, `HEARTBEAT`, `LEAVE`. |
| **Ordered chat** | Broadcast group messages, assign per-sender sequence numbers, buffer gaps, and deliver FIFO history to the CLI. | `ChatManager`, sender hold-back queue; `CHAT_MSG`; optional addressed `PRIVATE_MSG`. |
| **Distributed storage** | Split/reassemble files, maintain manifests and chunk locations, place replicas across peers, and sync/rebalance on peer join. | `FileChunker`, `ManifestRegistry`, `ReplicaManager`; `FILE_ANNOUNCE`, `CHUNK_STORE`. |
| **Parallel transfer** | Fetch different chunks concurrently from known holders, verify hashes, retry missing chunks from another holder, and report progress. | `MultiSourceDownloader`, worker pool, fault handler; `CHUNK_REQUEST`, `CHUNK_DATA`. |

### Main relationships

1. The CLI translates user actions into subsystem calls and displays delivered chat, peer state, file manifests, and download progress.
2. Chat, membership, storage, and transfer send and receive typed messages through the protocol subsystem. They do not open their own UDP sockets.
3. Membership supplies active-peer information to storage placement and transfer scheduling. A departure event is published to interested subscribers, including the downloader and replica manager.
4. Storage owns file/chunk metadata and local chunk access. Transfer reads the manifest and requests chunks; it does not change the manifest's source of truth without storage operations.
5. Protocol payloads carry serialized subsystem messages. Packet encoding and validation remain independent of chat ordering, storage policy, and CLI behavior.

## 2. Process and concurrency view

Each peer is a single OS process with a small set of long-lived threads and a bounded pool for independent chunk requests. Shared state is protected by locks or accessed through thread-safe subsystem methods. Network callbacks should enqueue work or invoke short handlers; slow disk operations and blocking downloads must not stall packet reception.

| Execution flow | Work performed | Concurrency rule |
| --- | --- | --- |
| **UDP listener thread** | Receives datagrams, validates the DBP header, sends required ACKs, suppresses duplicates, and dispatches new packets to handlers. | Keep receive/ACK handling responsive; do not wait for a whole file transfer in this thread. |
| **ARQ retransmission monitor** | Checks unacknowledged reliable sends and resends packets after the configured ACK timeout, up to the retry limit. | Synchronize access to the unacknowledged-send buffer; stop cleanly when the socket closes. |
| **Heartbeat monitor** | Periodically sends heartbeats and expires peers whose last-seen time exceeds the timeout. | Publish departure events outside peer-table locks to avoid callback deadlocks. |
| **CLI/main thread** | Parses commands, initiates chat/share/download/leave actions, and renders status. | Background output must coordinate with prompt rendering; shutdown signals workers and closes sockets. |
| **Download worker pool** | Requests distinct chunks from eligible replica peers, verifies chunk digests, and returns results to the downloader coordinator. | Bound worker count; do not assign the same unfinished chunk twice unless retrying after a timeout/failure. |

The downloader coordinator tracks each chunk as pending, in progress, complete, or awaiting retry. A peer-left callback and a per-request timeout can both trigger reassignment. State updates are synchronized so that late responses do not overwrite verified data or cause duplicate assembly. Shutdown should signal background threads and use socket timeouts or another wake-up mechanism so they can exit promptly.

## 3. Development view

The source tree follows subsystem boundaries documented in the repository README. The ownership column identifies the team's assigned implementation area; it does not grant one module permission to bypass another module's interface.

| Package/path | Responsibility | Allowed dependency direction |
| --- | --- | --- |
| `src/protocol/` | Constants, message types, packet codec, UDP transport, reliability. | Lowest-level application package; does not import chat, membership, storage, transfer, or CLI. |
| `src/membership/` | Peer records, discovery, heartbeat/liveness. | May use protocol transport; publishes membership events and active-peer snapshots. |
| `src/chat/` | Group/private message handling and per-sender FIFO delivery. | May use protocol and membership interfaces; must not access storage internals. |
| `src/storage/` | Chunking, hashing, manifests, replica placement, join-time storage sync. | May use protocol transport and membership snapshots; exposes manifest/chunk operations to transfer. |
| `src/transfer/` | Multi-source scheduling, chunk verification, retries, failover. | May use protocol, membership events, and public storage/manifest APIs; does not own sockets or duplicate manifest policy. |
| `src/cli/` | Application assembly, command parsing, terminal I/O, coordinated shutdown. | Top-level composition root; may call subsystem interfaces but subsystem packages must not import the CLI. |
| `tests/` | Unit and integration tests grouped by subsystem and protocol behavior. | Tests can construct multiple peers with localhost sockets or fakes; production packages do not import tests. |
| `scripts/` | Demo and benchmark utilities. | May compose public application interfaces; not imported by the core runtime. |
| `docs/` | Requirements, architecture decisions, diagrams, and benchmark report. | Describes and records design; does not create runtime dependencies. |

### Dependency and interface rules

- Keep protocol encoding, transport reliability, and subsystem policy separate. `ReliableUDPSocket` transports packets; chat/storage/transfer decide what those packets mean.
- Pass dependencies such as transport, peer lookup, clock, and event callbacks into managers where practical. This makes unit tests deterministic and avoids hidden global state.
- Use narrow public methods for manifest lookups, chunk reads/writes, peer snapshots, and departure subscriptions. Avoid direct mutation of another package's dictionaries.
- Avoid circular imports. In particular, membership reports departures through callbacks/events; it must not import the transfer fault handler. The application composition root wires the callback to interested consumers.
- Keep file metadata separate from chunk bytes. Manifests advertise identity, size, hashes, and holders; local storage owns the actual chunk data.

## 4. Physical view

The deployment target is a set of peer processes on LAN-connected machines. Each process binds a UDP port, has a peer identity and local shared/chunk directories, and exchanges DBP datagrams directly with other peers. LAN broadcast discovers peers on the local broadcast domain. An optional known bootstrap address can introduce a newcomer to a peer list; after discovery, peers communicate directly.

```mermaid
flowchart LR
    U1[User 1] --> P1[Peer 1\nCLI + UDP socket\nlocal chunks]
    U2[User 2] --> P2[Peer 2\nCLI + UDP socket\nlocal chunks]
    U3[User 3] --> P3[Peer 3\nCLI + UDP socket\nlocal chunks]
    U4[User 4] --> P4[Peer 4\nCLI + UDP socket\nlocal chunks]
    P1 <-->|DBP v1 over UDP| P2
    P1 <-->|DBP v1 over UDP| P3
    P1 <-->|DBP v1 over UDP| P4
    P2 <-->|DBP v1 over UDP| P3
    P2 <-->|DBP v1 over UDP| P4
    P3 <-->|DBP v1 over UDP| P4
    LAN((LAN broadcast domain)) -. JOIN discovery .-> P1
    LAN -. JOIN discovery .-> P2
    LAN -. JOIN discovery .-> P3
    LAN -. JOIN discovery .-> P4
```

The diagram shows logical connectivity, not a requirement for a full mesh of permanent connections: UDP peers send datagrams to known addresses as needed. A local peer stores only its assigned chunks and replicas. Network segmentation, host firewalls, unavailable broadcast, and peers behind incompatible NAT can prevent discovery or direct communication; the initial project topology assumes peers can exchange UDP traffic on the LAN or through a configured reachable bootstrap peer.

## 5. Scenarios (+1)

### Scenario A — A new peer joins and synchronizes file state

1. The new peer starts its UDP listener and announces `JOIN` by LAN broadcast or to a configured bootstrap address.
2. An active peer records the sender in its `PeerTable` and replies with `PEER_LIST`; peers refresh `last_seen` on valid traffic and heartbeats.
3. Active peers advertise known file manifests with `FILE_ANNOUNCE`. The new peer merges metadata through the manifest API.
4. Storage placement identifies chunks that should be rebalanced. Existing holders send selected chunk data to the newcomer using `CHUNK_STORE`.
5. The receiver reassembles each chunk if it spans datagrams, validates its SHA-256 digest, stores it, and updates holder metadata. A file is advertised as sufficiently replicated only when placement reaches `R >= 2` distinct peers.

**Result:** the newcomer can discover peers and files, and may become a replica holder. A bootstrap peer is not required for subsequent transfers once the peer list is known.

### Scenario B — Ordered group chat with packet loss

1. The sender assigns the next per-sender sequence number, encodes a `CHAT_MSG`, and sends it reliably to each active peer.
2. If a datagram is lost, the sender's ARQ monitor retransmits it after the ACK timeout. A receiver ACKs a valid packet; duplicate packets are ACKed again but delivered to the application only once.
3. The receiver's FIFO hold-back queue delivers the expected sequence and buffers later sequences until the gap arrives. When the missing packet is received, it drains all now-consecutive buffered messages.
4. The chat manager records and displays messages in per-sender order. Messages from different senders may interleave differently at different peers; total ordering is not a project guarantee.
5. If retry limits are exhausted, the transport reports failure to the caller. The chat layer must expose an unresolved gap or peer failure rather than silently claiming complete delivery.

**Result:** transient packet loss and duplicate retransmissions do not cause duplicate display or per-sender reordering, provided missing messages eventually arrive within the retry policy.

### Scenario C — A source peer leaves during a multi-source download

1. The downloader reads the file manifest and schedules distinct chunks across available holder peers using a bounded worker pool.
2. Each chunk response is reassembled, checked against its advertised chunk hash, and marked complete only after verification.
3. If a source stops responding, either the heartbeat monitor marks it departed or the chunk request times out. The coordinator marks that source unavailable for this download and retries its incomplete chunks from surviving holders.
4. Verified chunks remain complete; only missing or incomplete chunks are reassigned. Late responses from the failed source are accepted only if they match an outstanding chunk and pass hash validation.
5. Once every chunk is present, storage reassembles the file in index order and verifies the whole-file SHA-256 before reporting success.

**Result:** the download completes when every needed chunk has at least one surviving reachable replica. If no surviving replica has a required chunk, the downloader reports failure rather than producing an unverified file.

## 6. C4 context diagram

```mermaid
C4Context
    title Digital Baithak — System Context

    Person(user, "Peer user", "Joins a group, chats, shares files, and downloads files.")
    System(db, "Digital Baithak", "Serverless UDP peer-to-peer group chat and distributed file sharing.")
    System_Ext(bootstrap, "Optional bootstrap peer", "Introduces a newcomer to known peers; not a central service required after joining.")
    System_Ext(localfs, "Local file system", "Stores user-shared files and the peer's assigned chunk replicas.")

    Rel(user, db, "Uses CLI to chat, share, and download")
    Rel(db, db, "Discovers peers and exchanges chat, manifests, and chunks over DBP v1 / UDP")
    Rel(db, bootstrap, "Sends JOIN and obtains a peer list when configured")
    Rel(db, localfs, "Reads shared files; stores and reassembles chunks")
```

## 7. C4 container diagram

```mermaid
C4Container
    title Digital Baithak — Containers within one peer

    Person(user, "Peer user", "Uses commands and reads chat/download output.")

    System_Boundary(peer, "Digital Baithak peer process") {
        Container(cli, "CLI", "Python 3.11", "Parses commands, assembles managers, renders output, coordinates shutdown.")
        Container(membership, "Membership", "Python package", "Discovers peers, tracks liveness, and publishes departure events.")
        Container(chat, "Chat", "Python package", "Routes group/private messages and enforces per-sender FIFO delivery.")
        Container(storage, "Distributed storage", "Python package + local files", "Chunks, hashes, advertises, places, and stores replicated chunks.")
        Container(transfer, "Parallel transfer", "Python package", "Fetches chunks concurrently, verifies data, and retries after failures.")
        Container(protocol, "DBP v1 protocol and UDP transport", "Python package + UDP socket", "Encodes packets and provides ACK/retry/deduplication above UDP.")
    }

    System_Ext(peers, "Other Digital Baithak peers", "Other peer processes that exchange DBP v1 datagrams.")
    System_Ext(filesystem, "Local file system", "Shared source files, chunk store, and download destinations.")

    Rel(user, cli, "Runs commands")
    Rel(cli, membership, "Starts discovery and reads peer state")
    Rel(cli, chat, "Sends messages and receives deliveries")
    Rel(cli, storage, "Shares files and lists manifests")
    Rel(cli, transfer, "Starts downloads and displays progress")
    Rel(membership, protocol, "Sends/receives JOIN, PEER_LIST, HEARTBEAT, LEAVE")
    Rel(chat, protocol, "Sends/receives CHAT_MSG and PRIVATE_MSG")
    Rel(storage, protocol, "Sends/receives FILE_ANNOUNCE and CHUNK_STORE")
    Rel(transfer, protocol, "Sends/receives CHUNK_REQUEST and CHUNK_DATA")
    Rel(transfer, membership, "Reads active peers and subscribes to departures")
    Rel(transfer, storage, "Reads manifests and verified chunk storage APIs")
    Rel(storage, membership, "Reads active peer snapshots for replica placement")
    Rel(protocol, peers, "Exchanges DBP v1 packets over UDP")
    Rel(storage, filesystem, "Reads source files and writes chunk replicas")
    Rel(transfer, filesystem, "Writes verified reassembled downloads")
```

## 8. Risks and design checks

- **Packet and chunk size:** define a fragmentation envelope compatible with the 60,000-byte maximum payload and test reassembly, duplicate fragments, timeout, and hash failure.
- **Replica guarantees:** `R >= 2` is achievable only when enough distinct peers are available; the UI and manifest should report under-replicated files honestly.
- **Ordering gaps:** bounded retries cannot guarantee delivery through permanent loss or a departed sender. The application must make this failure visible and define how a missing sequence is recovered or retired.
- **Manifest consistency:** peer departures can invalidate advertised holders. Remove departed holders and avoid scheduling chunks from peers already considered dead for a download.
- **Concurrency and shutdown:** protect shared registries, bound worker counts, and make listeners, retransmission loops, and workers stoppable.
- **Security scope:** peer IDs and SHA-256 provide identity labels and integrity checks, not authentication, confidentiality, or protection from malicious peers. Do not describe private messages as encrypted unless an encryption design is added and reviewed.

## References

- Project constraints and package layout: [`README.md`](../../README.md)
- Assigned scope and DB-10 deliverables: [`README_SOBAN.md`](../members/README_SOBAN.md)
