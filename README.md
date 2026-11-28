# 🪑 digital_baithak — Decentralized P2P Group Chat & File Sharing over UDP

> A serverless, fault-tolerant peer-to-peer (P2P) group communication and distributed file-sharing system built strictly on top of **UDP**, featuring a custom Reliable UDP (RUDP) transport layer, decentralized peer discovery, ordered group chat, and multi-source parallel downloads.

---

## 📋 Table of Contents
1. [Overview](#-overview)
2. [Core Features](#-core-features)
3. [System Architecture](#-system-architecture)
4. [Custom Wire Protocol Specification](#-custom-wire-protocol-specification)
5. [Design Trade-offs & Engineering Decisions](#-design-trade-offs--engineering-decisions)
6. [Team Architecture & Work Distribution](#-team-architecture--work-distribution)
7. [Getting Started](#-getting-started)
8. [Testing & Fault-Tolerance Demo](#-testing--fault-tolerance-demo)
9. [Repository Structure](#-repository-structure)

---

## 🎯 Overview

Traditional chat and file-sharing applications rely on TCP and a central server—creating a single point of failure, traffic bottlenecks, and centralized storage dependencies. **`digital_baithak`** removes all central coordination: every participant acts simultaneously as client, server, and storage peer over raw **UDP sockets**.

Because UDP is connectionless and unreliable, this project implements a custom **Application-Layer Transport Protocol** supporting:
* Sequence numbers, acknowledgments (`ACK`), and retransmission timers (excluding congestion control).
* Deduplication and per-sender in-order message delivery.
* Distributed file chunking ($\ge 2\text{x}$ replication across peers) with multi-source parallel downloads and automatic failover if a peer crashes mid-transfer.

---

## ✨ Core Features

* **Zero-Server Peer Discovery & Membership:**
  * Discovers peers without a central server via LAN broadcast/multicast or a temporary bootstrap peer (not required after joining).
  * Maintains an up-to-date **Active Peer Table** and detects peer joins, graceful leaves, and sudden crashes via periodic `HEARTBEAT` probes.
* **Reliable, Ordered Group Chat:**
  * Any peer can broadcast messages to the group.
  * Per-sender sequence tracking and hold-back buffers guarantee **exact sender-order delivery** and **zero duplicates**, even when UDP packets are lost or reordered.
* **Custom Reliable UDP (RUDP) Layer:**
  * Implements TCP-like reliability (sequence numbers, ACKs, timeouts, retransmissions, and checksums) over UDP datagrams.
* **Distributed Chunked File Storage:**
  * Each participant shares at least two files ($\ge 2\text{ MB}$ each).
  * Files are split into fixed-size chunks distributed across peers so **no single peer holds an entire file**, while every chunk is stored on **at least two peers** to prevent data loss when a peer leaves.
  * Newly joining peers automatically receive the shared file catalog and chunk locations and take over their share of chunk storage.
* **Multi-Source Download & Fault Tolerance:**
  * Any peer can download a complete shared file by fetching different chunks concurrently from $\ge 2$ peers in parallel, verifying chunk/file integrity.
  * **Seamless Failover:** If a seeding peer leaves or crashes mid-download, the downloading peer switches to a surviving replica and completes the transfer uninterrupted.

---

## 🏗️ System Architecture

```
+-------------------------------------------------------------------+
|                        User Interface (CLI / TUI)                 |
|      [Group Chat View]   [Active Peers]   [File Transfers]        |
+---------------------------------+---------------------------------+
                                  |
         +------------------------+------------------------+
         |                                                 |
         v                                                 v
+---------------------------------+       +-------------------------+
|       Group Chat Manager        |       | Distributed File Engine |
| - Per-sender sequence tracking  |       | - Fixed-size chunker    |
| - Hold-back reordering queue    |       | - >=2x replica placement|
| - State/metadata sync on join   |       | - Parallel multi-source |
+----------------+----------------+       | - Failover & checksums  |
                 |                        +------------+------------+
                 |                                     |
                 +------------------+------------------+
                                    |
                                    v
+-------------------------------------------------------------------+
|               Membership & Failure Detection Module               |
|    - LAN Broadcast / Bootstrap JOIN & LEAVE                       |
|    - Active Peer Table  |  Periodic HEARTBEAT & Crash Timeouts    |
+---------------------------------+---------------------------------+
                                  |
                                  v
+-------------------------------------------------------------------+
|              Reliable UDP (RUDP) & Multiplexer Layer              |
|    - Binary Header Framing (Network Byte Order / Big-Endian)      |
|    - Sequence Numbers, ACKs, Retransmission Timers, Deduplication |
+---------------------------------+---------------------------------+
                                  |
                                  v
                         [ Raw UDP Socket ]
```

---

## 📡 Custom Wire Protocol Specification

All multi-byte integer fields use **Network Byte Order (Big-Endian)**. Every UDP datagram starts with a fixed **24-byte header** followed by a variable-length payload. (Full specification available in [`docs/PROJECT_SPECIFICATION.md`](docs/PROJECT_SPECIFICATION.md)).

### 1. Common Binary Header (24 Bytes)

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|  Version (1B) | Msg Type (1B) |          Flags (2B)           |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        Sender ID (4B)                         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                     Sequence Number (4B)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                  Acknowledgment Number (4B)                   |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|      Payload Length (2B)      |      Header Checksum (2B)     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                     Message / Stream ID (4B)                  |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                    Variable Payload (...)                     |
```

| Field | Size | Description |
| :--- | :--- | :--- |
| `Version` | 1 Byte | Protocol version (`0x01`). Packets with mismatched versions are dropped. |
| `Msg Type` | 1 Byte | Operation code identifying the message type (`JOIN`, `LEAVE`, `HEARTBEAT`, `CHAT`, `ACK`, `CHUNK_REQUEST`, `CHUNK_DATA`, etc.). |
| `Flags` | 2 Bytes | Bitmask (`0x0001`: `ACK_REQ`, `0x0002`: `IS_RETRANSMIT`, `0x0004`: `END_OF_STREAM`). |
| `Sender ID` | 4 Bytes | Unique 32-bit identifier of the originating peer. |
| `Sequence Number` | 4 Bytes | Monotonically increasing sequence number per sender/stream. |
| `Ack Number` | 4 Bytes | Sequence number being acknowledged (used in `ACK` or piggybacked). |
| `Payload Length` | 2 Bytes | Length of the payload in bytes (excluding the 24-byte header). |
| `Header Checksum` | 2 Bytes | CRC-16 checksum over header and payload to detect bit corruption. |
| `Stream / File ID` | 4 Bytes | Identifies specific file transfer streams (`0x00000000` for control/chat). |

### 2. Core Message Types (`Msg Type`)

| Code | Name | Reliability | Description |
| :--- | :--- | :--- | :--- |
| `0x01` | `DISCOVER` | Best-Effort | LAN broadcast/multicast probe to locate active peers upon startup. |
| `0x02` | `JOIN` | Reliable (`ACK`) | Announces new peer arrival, listening endpoint, and shared file metadata. |
| `0x03` | `JOIN_SYNC` | Reliable (`ACK`) | Syncs active peer list, message history, and global chunk map to the new peer. |
| `0x04` | `LEAVE` | Reliable (`ACK`) | Graceful departure notification triggering chunk re-replication. |
| `0x05` | `HEARTBEAT` | Best-Effort | Periodic liveness probe ($T_h = 2\text{s}$; node declared crashed after $3 \times T_h = 6\text{s}$). |
| `0x06` | `CHAT` | Reliable (`ACK`) | Broadcast group chat message ordered by per-sender sequence number. |
| `0x07` | `ACK` | Unacknowledged | Confirms receipt of a reliable packet (`Seq Num` echoed in `Ack Num`). |
| `0x08` | `CHUNK_STORE` | Reliable (`ACK`) | Pushes a file chunk to a peer to maintain distributed storage replication ($\ge 2$ peers). |
| `0x09` | `CHUNK_REQUEST` | Reliable (`ACK`) | Requests a specific `(File ID, Chunk Index)` from a replica holder. |
| `0x0A` | `CHUNK_DATA` | Reliable (`ACK`) | Transfers requested chunk bytes along with its integrity checksum. |

---

## ⚖️ Design Trade-offs & Engineering Decisions

| Trade-off Area (WP2) | Conflicting Requirements | Architectural Choice in `digital_baithak` |
| :--- | :--- | :--- |
| **Speed vs. Reliability** | Retransmissions and ACKs add latency, whereas raw UDP drops packets under load. | **Windowed Selective ARQ** ($W = 16$) for bulk `CHUNK_DATA` transfers paired with fast timeout retransmissions for small `CHAT` packets. |
| **Replication vs. Storage & Bandwidth** | Higher replication increases fault tolerance but multiplies disk usage and join/leave sync bandwidth. | **Replication factor** $R = 2$ distributed across distinct peers so no single node holds 100% of any file while surviving single-node crashes. |
| **Chat Latency vs. File Throughput** | Heavy multi-source file downloads can saturate UDP sockets and delay interactive chat messages. | **Priority Packet Demultiplexer**: Control (`HEARTBEAT`, `ACK`) and `CHAT` packets are queued ahead of bulk `CHUNK_DATA` worker threads. |

---

## 👥 Team Architecture & Work Distribution

Every member implements against the exact same wire specification so separate peer builds interoperate seamlessly:

* **Member 1 — Wire Protocol & Reliable UDP (RUDP) Engine:**
  * Binary header serialization/deserialization, CRC-16 verification, UDP socket demultiplexer, sequence/ACK state machine, retransmission timers, and duplicate suppression.
* **Member 2 — Peer Discovery, Membership & Failure Detection:**
  * LAN broadcast/bootstrap discovery, `JOIN`/`JOIN_SYNC`/`LEAVE` handshakes, thread-safe Active Peer Table, periodic `HEARTBEAT` scheduler, and timeout crash notifications.
* **Member 3 — Ordered Group Chat & User Interface:**
  * Per-sender sequence tracking, out-of-order hold-back queues, chat history sync on join, and interactive CLI/TUI displaying chat, peers, and transfer progress.
* **Member 4 — Distributed Storage, Multi-Source Transfer & Failover:**
  * Fixed-size file chunking, SHA-256 integrity checks, $\ge 2\text{x}$ replica distribution & join rebalancing, parallel multi-source downloader, and live peer-crash failover.

---

## 🚀 Getting Started

### Prerequisites
* Python 3.10+ (or C++17 / Go / Java depending on your implementation branch)
* Standard socket & concurrency libraries (no central server or external broker required)

### Running a 4-Peer Swarm Locally

Open 4 separate terminals (or run across 4 machines on the same LAN), each pointing to a folder containing at least two files ($\ge 2\text{ MB}$ each):

```bash
# Clone the repository
git clone https://github.com/<your-username>/digital_baithak.git
cd digital_baithak

# Terminal 1 (Peer 1 - Initial Node)
python3 main.py --name "Peer1" --port 5001 --shared-dir ./peer1_files

# Terminal 2 (Peer 2)
python3 main.py --name "Peer2" --port 5002 --shared-dir ./peer2_files --bootstrap 127.0.0.1:5001

# Terminal 3 (Peer 3)
python3 main.py --name "Peer3" --port 5003 --shared-dir ./peer3_files --bootstrap 127.0.0.1:5001

# Terminal 4 (Peer 4)
python3 main.py --name "Peer4" --port 5004 --shared-dir ./peer4_files --bootstrap 127.0.0.1:5001
```

### Interactive Commands
* `/peers` — View all active peers and heartbeat status.
* `/files` — List shared files across the swarm and chunk replica locations.
* `/download <filename>` — Fetch a shared file concurrently from multiple peers.
* `/quit` — Send a graceful `LEAVE` notification and exit.
* `<message>` — Send an ordered message to the group chat.

---

## 🧪 Testing & Fault-Tolerance Demo

### Simulating Network Loss (Linux `tc netem`)
```bash
# Add 15% packet loss and 50ms delay on loopback to verify RUDP & chat ordering
sudo tc qdisc add dev lo root netem loss 15% delay 50ms 20ms

# Restore normal network conditions
sudo tc qdisc del dev lo root
```

### Live Demonstration Scenario (Mid-Download Node Termination)
1. Launch **at least 4 peers**, each sharing $\ge 2$ files ($\ge 2\text{ MB}$ each), verifying that chunks are distributed across peers ($\ge 2$ replicas per chunk, no single peer holding a complete file).
2. Initiate a file download on **Peer 4** (`/download sample_video.mp4`) pulling chunks in parallel from Peers 1, 2, and 3.
3. Abruptly terminate **Peer 2** (`kill -9` or `Ctrl+C`) while the download is in progress.
4. **Observed Result:** Surviving peers detect the missed heartbeats, update their membership tables, and Peer 4 automatically switches chunk requests to the remaining replica holders to complete and verify the file.

---

## 📂 Repository Structure

```text
digital_baithak/
├── docs/
│   ├── PROJECT_SPECIFICATION.md  # Complete problem statement, requirements & CEP mapping
│   └── final_report.pdf          # Protocol spec, flow diagrams & benchmark graphs
├── src/
│   ├── protocol/                 # Binary framing, CRC-16 & Reliable UDP engine
│   ├── membership/               # Broadcast discovery, JOIN/LEAVE & heartbeats
│   ├── chat/                     # Per-sender ordered group chat & hold-back buffers
│   ├── storage/                  # File chunking, >=2x replication, parallel download & failover
│   └── ui/                       # Interactive terminal interface
├── tests/                        # Packet-loss simulations & throughput benchmarks
├── main.py                       # Node entry point
└── README.md
```
