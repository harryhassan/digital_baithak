# Software Requirements Specification

## 1. Introduction

### 1.1 Purpose

This document specifies the requirements for Digital Baithak, a decentralized
multi-party chat and distributed file-sharing application for the Computer
Networks and Software Engineering project. It is the shared baseline for
implementation, testing, integration, and demonstration.

### 1.2 Scope

Digital Baithak enables at least four peers on a LAN to discover one another,
exchange ordered group messages, and share files without a central server or
central storage service. Every peer is both a UDP client and server. The system
must support peer churn, packet loss, duplicate packets, out-of-order delivery,
and a source peer leaving during a download.

The core runtime uses Python 3.11+ standard-library facilities. Pytest is used
for automated verification; congestion control, a central coordinator, and a
central file repository are explicitly outside the scope.

## 2. System Overview and Architecture

### 2.1 Peer-to-peer architecture

Each peer contains the following cooperating responsibilities:

| Component | Responsibility |
| --- | --- |
| Membership | Discover peers through LAN broadcast or an optional bootstrap peer, maintain liveness, and process join/leave events. |
| Protocol | Encode and decode all DBP v1 packets and validate their headers. |
| Reliable transport | Add acknowledgements, retransmission timers, sequence tracking, and duplicate suppression over UDP. |
| Chat | Broadcast group messages in sender order and optionally deliver private peer-to-peer messages. |
| Storage | Chunk files, maintain manifests, place replicas on distinct peers, and rebalance after joins/leaves. |
| Transfer | Fetch chunks concurrently from multiple sources, verify hashes, and retry through surviving replicas. |
| CLI | Configure a peer and expose peer, chat, sharing, download, status, and leave operations. |

There is no always-on server. A peer may use a bootstrap address only to find
the initial group; after joining, membership and data exchange remain
peer-to-peer.

### 2.2 DBP v1 wire contract

Every network packet has the exact big-endian 20-byte header `!BBHII8s`:

| Field | Size | Requirement |
| --- | ---: | --- |
| Magic | 1 byte | `0xDB` |
| Version | 1 byte | `0x01` |
| Message type | 2 bytes | Unsigned DBP message type |
| Sequence number | 4 bytes | Monotonic per-sender sequence number |
| Payload length | 4 bytes | Number of payload bytes |
| Sender ID | 8 bytes | ASCII 8-character hexadecimal peer ID |

The supported message types are `JOIN`, `PEER_LIST`, `HEARTBEAT`, `LEAVE`,
`CHAT_MSG`, `ACK`, `FILE_ANNOUNCE`, `CHUNK_STORE`, `CHUNK_REQUEST`,
`CHUNK_DATA`, and `PRIVATE_MSG`. Payloads are encoded consistently by the
protocol module and are never sent using a different header or byte order.

## 3. Functional Requirements

### FR-01 — Peer Discovery and Membership

1. A peer shall announce a join using LAN UDP broadcast or a configured
   bootstrap peer.
2. A joined peer shall maintain an active peer table containing peer ID,
   address, port, and last-seen time.
3. A peer shall exchange `PEER_LIST` information and send periodic
   `HEARTBEAT` messages.
4. A peer shall remove or mark inactive a peer whose heartbeat timeout expires,
   and shall process an explicit `LEAVE` message promptly.
5. Discovery shall not require a central server or persistent central registry.

### FR-02 — Ordered Reliable Group Chat

1. Any active peer shall broadcast a text message to all active peers using
   `CHAT_MSG`.
2. Each sender shall assign strictly increasing sequence numbers to its own
   outgoing chat messages.
3. Each receiver shall maintain a per-sender hold-back queue: messages ahead
   of the next expected sequence are buffered, the expected message is
   delivered, and consecutive buffered messages are then drained.
4. Messages from one sender shall be delivered in FIFO order and exactly once;
   messages from different senders may interleave.
5. The optional private-message operation shall deliver `PRIVATE_MSG` only to
   its addressed peer.

### FR-03 — Custom ARQ over UDP

1. Reliable operations shall use UDP datagrams and DBP v1 `ACK` messages.
2. A sender shall track unacknowledged sequence numbers and retransmit after a
   configurable timeout, subject to a bounded retry policy.
3. A receiver shall acknowledge valid packets and suppress duplicate delivery
   while remaining safe to acknowledge duplicate retransmissions.
4. Invalid magic, version, message type, sender ID, payload length, or truncated
   headers shall be rejected without being delivered to an application module.
5. Congestion control is not required, but retransmission and duplicate
   handling must work under packet loss.

### FR-04 — Distributed R >= 2 Chunk Storage

1. A peer shall share files of at least 2 MiB when requested by the CLI.
2. Files shall be split into fixed 65,536-byte chunks, except for the final
   shorter chunk.
3. Each chunk shall be stored on at least two distinct peers whenever the
   active membership permits it (`R >= 2`).
4. No single peer shall hold every chunk of a shared file.
5. The manifest shall identify the file, size, chunk count, chunk hashes, and
   current replica peer IDs.
6. A peer join or departure shall trigger fair placement or re-replication
   work where required to restore the replication target.

### FR-05 — Join-Time File Synchronization

1. A joining peer shall receive the active file manifest and chunk locations
   after membership discovery.
2. The group shall assign the joining peer a fair subset of chunks to store;
   the peer shall obtain those chunks from existing replicas using reliable
   transfer.
3. The joining peer shall advertise successful chunk ownership only after
   hash verification and durable local storage.
4. A join shall not make an existing file unavailable while synchronization is
   in progress.

### FR-06 — Parallel Multi-Source Download

1. A peer shall download a complete file by requesting different chunks from
   available replica peers in parallel.
2. A normal multi-source download shall use at least two source peers when
   two or more sources are available.
3. Each received chunk shall be checked against its manifest SHA-256 digest
   before it is accepted.
4. Failed, malformed, or hash-mismatched chunks shall be discarded and
   retried from another advertised replica.
5. The reassembled output shall match the manifest file size and whole-file
   SHA-256 digest.

### FR-07 — Mid-Download Fault Tolerance

1. If a source leaves, crashes, or times out during a download, the downloader
   shall mark that source unavailable and retry unfinished chunks from another
   replica.
2. Already verified chunks shall not be downloaded again solely because one
   source failed.
3. The download shall complete if at least one valid replica remains for every
   missing chunk and the network eventually permits delivery.
4. A peer departure shall trigger re-replication when the surviving membership
   falls below `R >= 2` and enough peers remain.

## 4. Non-Functional Requirements

### NFR-01 — Performance and latency

- On a healthy LAN, discovery and join announcements should become visible to
  active peers within 2 seconds.
- A healthy chat message should normally be delivered within 500 ms; loss may
  extend this through ARQ retransmission.
- File transfers should use concurrent chunk requests without blocking chat
  processing.

### NFR-02 — Integrity and correctness

- SHA-256 shall be used for chunk and complete-file integrity checks.
- The implementation shall preserve FIFO ordering per sender and shall not
  expose duplicate chat messages to the UI.
- Protocol parsing shall be deterministic, big-endian, and compatible with
  the exact DBP v1 header.

### NFR-03 — Concurrency and availability

- Membership heartbeats, packet reception, retransmission timers, chat
  delivery, storage operations, and downloads shall coexist without a single
  long-running operation blocking the peer.
- Shared peer tables, hold-back queues, manifests, and download state shall be
  protected against unsafe concurrent access.
- The system shall continue group chat while file chunks are being transferred.

### NFR-04 — Portability and maintainability

- Core runtime code shall target Python 3.11+ and the standard library.
- Components shall communicate through typed, testable interfaces and the
  documented protocol rather than private implementation details.
- Configuration shall support at least four peers on distinct UDP ports.

### NFR-05 — Security and operational limits

- Payload lengths and resource limits shall be validated before allocation or
  processing.
- The base project does not require encryption or authentication; these are
  extension points and are not acceptance criteria for the core sprint.

## 5. Scrum User Stories and Acceptance Criteria

### US-01 — Join the peer group (FR-01, FR-05)

**As a peer user, I want to discover and join a running group so that I can
chat and participate in file storage.**

- **Given** a peer has a UDP port and either LAN access or a bootstrap address,
  **when** it starts and sends `JOIN`, **then** active peers respond with a
  peer list and the new peer appears in membership state.
- **Given** the group has a manifest, **when** the peer completes join sync,
  **then** it has verified ownership of its assigned chunks and advertises them.

### US-02 — Send ordered group messages (FR-02, FR-03)

**As a peer user, I want to send a group message so that every participant sees
my messages in the order I sent them.**

- **Given** messages from one sender arrive as sequence 4, 2, 1, 3,
  **when** the receiver processes them, **then** it delivers 1, 2, 3, 4 once.
- **Given** a duplicate sequence 2 arrives, **when** sequence 2 was already
  delivered, **then** the duplicate is acknowledged or ignored but not shown.
- **Given** a packet is lost, **when** its sender retransmits after timeout,
  **then** the receiver acknowledges it and the hold-back queue can progress.

### US-03 — Share a replicated file (FR-04)

**As a peer user, I want to share a file so that the group can retrieve it even
if one storage peer leaves.**

- **Given** a file is at least 2 MiB, **when** I share it, **then** it is split
  into 64 KiB chunks and announced with hashes and replica locations.
- **Given** at least two active peers are available, **when** placement finishes,
  **then** every chunk has at least two distinct replica owners and no peer has
  every chunk.

### US-04 — Download from multiple sources (FR-06)

**As a peer user, I want to download chunks concurrently from multiple peers so
that a shared file completes efficiently and correctly.**

- **Given** a manifest lists replicas on at least two peers, **when** I start a
  download, **then** the downloader assigns outstanding chunks across at least
  two sources in parallel.
- **Given** a received chunk has the wrong SHA-256 digest, **when** validation
  runs, **then** the chunk is rejected and retried from a valid replica.
- **Given** all chunks pass validation, **when** reassembly completes, **then**
  output size and whole-file SHA-256 match the manifest.

### US-05 — Recover from source failure (FR-07)

**As a downloader, I want transfers to fail over to replicas so that a peer
failure does not corrupt or cancel my file.**

- **Given** a source disappears with unfinished chunks, **when** its timeout or
  leave is detected, **then** those chunks are retried from surviving replicas.
- **Given** some chunks were already verified, **when** failover occurs,
  **then** verified chunks remain intact and are not redundantly re-fetched.
- **Given** one valid replica remains for each missing chunk, **when** the
  network recovers, **then** the complete file is produced successfully.

### US-06 — Operate a peer from the CLI (FR-01 through FR-07)

**As a peer user, I want simple commands for peers, chat, sharing, downloads,
and leaving so that I can operate the demonstration without a central UI.**

- **Given** the peer is running, **when** I use `/peers`, `/files`, `/share`,
  `/download`, `/dm`, or `/leave`, **then** the corresponding operation is
  invoked and its success or failure is reported without crashing the peer.
- **Given** background traffic arrives while input is active, **when** a chat
  or transfer event is printed, **then** the terminal remains usable and no
  message is delivered twice.

## 6. Definition of Done

A story and its implementation are Done when:

1. The behavior is implemented within the owning module and follows the DBP v1
   protocol and ownership boundaries.
2. Unit or integration tests cover the normal path and relevant loss,
   duplication, ordering, or failure path.
3. `pytest -v` passes locally with no import errors.
4. Documentation, diagrams, and CLI behavior are updated where applicable.
5. The change is reviewed through a pull request, and the corresponding
   ClickUp task links the PR and is moved to `IN REVIEW` before review.
6. The implementation is compatible with at least four peers and does not
   introduce a central server or central storage dependency.

