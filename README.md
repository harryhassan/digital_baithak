# Digital Baithak (`digital_baithak`) — Serverless Multi-Party UDP P2P Chat & Distributed File Sharing

**Course Context:** Computer Networks (CN CEP) + Software Engineering (SE Project)  
**Sprint Window:** Saturday, Nov 28, 2026 – Sunday, Dec 6, 2026 (9 Days)  
**Repository:** `https://github.com/harryhassan/digital_baithak`

---

## 1. Universal AI Context (Read First by Antigravity / Claude / GPT / Codex / Copilot)
**Digital Baithak** is a zero-central-server, zero-central-storage peer-to-peer (P2P) group communication and distributed file-sharing desktop/CLI application built over **pure UDP (`SOCK_DGRAM`)** in **Python 3.11+**.

### Core Functional & Protocol Rules (Non-Negotiable)
1. **No Central Server / No Central Storage:** Every peer acts simultaneously as client and server. Peers discover each other via LAN UDP broadcast (`255.255.255.255`) or an optional bootstrap peer (not required after joining).
2. **Custom Reliable UDP (`DBP v1`):** Implements TCP-like reliability over UDP (per-sender sequence numbers, `ACK` packets, retransmission timers, duplicate packet suppression). Congestion control is omitted per CN specification.
3. **Wire Header Format (20 Bytes, Big-Endian `!BBHII8s`):**
   * `magic` (`1B`): `0xDB`
   * `version` (`1B`): `0x01`
   * `msg_type` (`2B`, `uint16`):
     * `0x01` `JOIN`
     * `0x02` `PEER_LIST`
     * `0x03` `HEARTBEAT`
     * `0x04` `LEAVE`
     * `0x05` `CHAT_MSG`
     * `0x06` `ACK`
     * `0x07` `FILE_ANNOUNCE`
     * `0x08` `CHUNK_STORE`
     * `0x09` `CHUNK_REQUEST`
     * `0x0A` `CHUNK_DATA`
     * `0x0B` `PRIVATE_MSG`
   * `seq_num` (`4B`, `uint32`): Monotonic per-sender sequence number
   * `payload_len` (`4B`, `uint32`): Payload byte length
   * `sender_id` (`8B`, `ascii`): 8-char hex Peer ID
4. **Ordered Group Chat:** Messages from the same sender must be delivered to every peer in strict FIFO order without duplicates, even under packet loss.
5. **Distributed File Storage:**
   * Every participant shares at least **2 files ($\ge 2\text{ MB}$ each)**.
   * Fixed chunk size: **`65536` bytes (`64 KB`)**.
   * Replication factor **$R \ge 2$** across distinct peers; **no single peer holds 100% of a file's chunks**.
6. **Join Sync & Multi-Source Fault-Tolerant Download:**
   * Joining peers receive active file/chunk metadata and take over a fair share of chunks.
   * Downloads fetch chunks **in parallel from $\ge 2$ source peers** and verify SHA-256 hashes.
   * If a source peer crashes or leaves mid-download, the downloader seamlessly switches to surviving replicas and completes the file.
7. **Standard Library Only (Core Runtime):** Use only Python 3.11+ standard libraries (`socket`, `struct`, `threading`, `hashlib`, `json`, `os`, `time`, `uuid`, `concurrent.futures`). `pytest` is used for tests and `matplotlib` only in `scripts/benchmark_runner.py`.

---

## 2. Team & Strict Directory Ownership (Zero Merge Conflicts)
| Role & Member | GitHub Handle | Exclusive Editable Paths |
| :--- | :--- | :--- |
| **Owner + Lead 1:** Hassan Ali | `@harryhassan` | `README.md`, `AGENTS.md`, `docs/owner/`, `docs/members/`, `src/protocol/`, `src/membership/`, `docs/se/ADR/ADR-001.md`, `docs/se/ADR/ADR-002.md`, `docs/se/diagrams/sequence_join_chat.mmd`, `docs/se/diagrams/deployment.mmd`, `tests/test_protocol_and_discovery.py` |
| **Lead 2:** Hamza Imran | `@HmzIrn` | `src/chat/`, `src/cli/`, `docs/se/SRS.md`, `docs/se/ADR/ADR-003.md`, `docs/se/diagrams/use_case.mmd`, `docs/se/diagrams/activity_chat_join.mmd`, `tests/test_chat_ordering.py` |
| **Lead 3:** M. Soban Hussain | `@M-Soban-Hussain` | `src/storage/`, `docs/se/ARCHITECTURE_4PLUS1.md`, `docs/se/ADR/ADR-004.md`, `docs/se/diagrams/class_diagram.mmd`, `docs/se/diagrams/state_peer_chunk.mmd`, `tests/test_distributed_storage.py` |
| **Lead 4:** Hamza Mudassir | `@hamzamudassir` | `src/transfer/`, `scripts/`, `.github/workflows/ci.yml`, `docs/cn_report/`, `tests/test_fault_tolerant_download.py` |

---

## 3. Repository Structure
```text
digital_baithak/
├── AGENTS.md
├── README.md
├── .github/workflows/ci.yml
├── docs/
│   ├── owner/
│   │   ├── README_HASSAN_OWNER.md
│   │   └── CLICKUP_MAP.md
│   ├── members/
│   │   ├── README_HASSAN_DEV.md
│   │   ├── README_HAMZA_IMRAN.md
│   │   ├── README_SOBAN.md
│   │   └── README_HAMZA_MUDASSIR.md
│   ├── se/
│   │   ├── SRS.md
│   │   ├── ARCHITECTURE_4PLUS1.md
│   │   ├── ADR/ (ADR-001.md .. ADR-004.md)
│   │   └── diagrams/ (*.mmd Mermaid diagrams)
│   └── cn_report/
│       ├── PROTOCOL_SPEC.md
│       ├── BENCHMARKS.md
│       └── graphs/
├── src/
│   ├── protocol/
│   ├── membership/
│   ├── chat/
│   ├── storage/
│   ├── transfer/
│   └── cli/
├── scripts/
└── tests/
```

---

## 4. Environment Setup & Running Tests

### Prerequisites
- **Python 3.11+** (core runtime uses Python standard library only).
- **Testing:** `pytest`
- **Benchmark graphs (optional, `scripts/benchmark_runner.py` only):** `matplotlib`

```bash
git clone https://github.com/harryhassan/digital_baithak.git
cd digital_baithak
python -m pip install pytest
```

### Run the Full Test Suite
```bash
python -m pytest -v
```
This runs the unit and localhost UDP integration tests across protocol/discovery (`tests/test_protocol_and_discovery.py`), ordered group & private chat (`tests/test_chat_ordering.py`), distributed chunking/replication (`tests/test_distributed_storage.py`), and multi-source fault-tolerant downloads (`tests/test_fault_tolerant_download.py`).

---

## 5. Quickstart: Running 4 Decentralized Peers (`DB-09` CLI)

> **Note:** The interactive CLI entrypoint (`src/cli/app.py`, tracked under `DB-09`) wires together the already-merged `src/protocol/`, `src/membership/`, `src/chat/`, `src/storage/`, and `src/transfer/` subsystems.

Open 4 separate terminals in the repository root and launch 4 peer processes on UDP ports `9001`–`9004`:

```bash
# Terminal 1 — Peer 1
python -m src.cli.app --port 9001 --name Peer1 --shared-dir ./shared/peer1

# Terminal 2 — Peer 2 (discovers via LAN broadcast or optional bootstrap)
python -m src.cli.app --port 9002 --name Peer2 --bootstrap 127.0.0.1:9001 --shared-dir ./shared/peer2

# Terminal 3 — Peer 3
python -m src.cli.app --port 9003 --name Peer3 --bootstrap 127.0.0.1:9001 --shared-dir ./shared/peer3

# Terminal 4 — Peer 4
python -m src.cli.app --port 9004 --name Peer4 --bootstrap 127.0.0.1:9001 --shared-dir ./shared/peer4
```

On a shared LAN subnet, `--bootstrap` can be omitted to rely solely on UDP broadcast (`255.255.255.255` across ports `9001–9010`). When `--bootstrap` is used, it only exchanges initial `JOIN` / `PEER_LIST` membership; all subsequent chat, heartbeats, and chunk transfers occur directly peer-to-peer.

### Interactive Terminal Commands
| Command | Action |
| :--- | :--- |
| `<message text>` | Broadcast an ordered group chat message (`CHAT_MSG`) to all active peers |
| `/peers` | List currently active peers and UDP endpoints |
| `/share <filepath>` | Split a file (`>= 2 MB` recommended) into `64 KB` chunks, stripe across peers (`R >= 2`), and announce manifest |
| `/files` | List announced group files, SHA-256 IDs, and chunk replica holders |
| `/download <file_id> <dest_path>` | Fetch chunks in parallel from `>= 2` peers with automatic crash failover and SHA-256 verification |
| `/dm <peer_id> <text>` | Send a direct 1-to-1 private message (`PRIVATE_MSG`) to a single active peer |
| `/leave` | Broadcast `LEAVE` (`0x04`) and exit cleanly (`Ctrl+C` triggers abrupt crash detection via `HeartbeatMonitor`) |

### Automated 4-Peer Demo & CN Benchmarks (`DB-16`)
```bash
# Automated 4-peer crash-failover demonstration
python scripts/demo_4_peers.py

# Packet-loss, multi-source throughput, and failover recovery benchmarks -> docs/cn_report/graphs/
python -m pip install matplotlib
python scripts/benchmark_runner.py
```

---

## 6. Architecture, Protocol & SE Documentation
- **SRS & Requirements:** [docs/se/SRS.md](docs/se/SRS.md)
- **4+1 Architecture View:** [docs/se/ARCHITECTURE_4PLUS1.md](docs/se/ARCHITECTURE_4PLUS1.md)
- **Wire Protocol Specification:** [docs/cn_report/PROTOCOL_SPEC.md](docs/cn_report/PROTOCOL_SPEC.md)
- **ADRs:** [ADR-001](docs/se/ADR/ADR-001.md) (Reliable UDP), [ADR-002](docs/se/ADR/ADR-002.md) (Hybrid Membership), [ADR-003](docs/se/ADR/ADR-003.md) (FIFO Chat Hold-Back), [ADR-004](docs/se/ADR/ADR-004.md) (Distributed Storage & Fragmentation)
- **Mermaid Diagrams:** [Use Case](docs/se/diagrams/use_case.mmd) · [Class Diagram](docs/se/diagrams/class_diagram.mmd) · [Activity](docs/se/diagrams/activity_chat_join.mmd) · [Sequence](docs/se/diagrams/sequence_join_chat.mmd) · [State](docs/se/diagrams/state_peer_chunk.mmd) · [Deployment](docs/se/diagrams/deployment.mmd)