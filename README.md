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