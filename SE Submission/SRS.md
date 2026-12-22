# Software Requirements Specification (SRS) — Digital Baithak (v2.0)

**Course:** EC-360 Software Engineering (Fall 2026) & Computer Networks (CN CEP)  
**Instructor:** Dr. Ali Saeed Khan  
**Group:** Hassan Ali (`@harryhassan`), Hamza Imran (`@HmzIrn`), M. Soban Hussain (`@M-Soban-Hussain`), Hamza Mudassir (`@hamzamudassir`)  
**Repository:** https://github.com/harryhassan/digital_baithak (`main` @ `e29df53`)  
**Standard Alignment:** IEEE Std 830 / ISO/IEC/IEEE 29148 & EC-360 Week 5 Agile Requirements Engineering  
**Updated:** 2026-12-20

> **Note:** The original baseline IEEE 830 PDF is preserved at [`Digital_Baithak_SRS_IEEE830.pdf`](Digital_Baithak_SRS_IEEE830.pdf). This v2.0 SRS extends that baseline with Sprint 2 deliverables (`DB-17` C11 native edition, PySide6 GUI/EXE, `TRANSFER_STATUS` `0x0C`, 1200 B LAN fragment cap, quantified NFR metrics, Constraints, 12 INVEST User Stories, and a full RTM).

---

## 1. Introduction

### 1.1 Purpose & Scope
Digital Baithak is a **zero-central-server, zero-central-storage** peer-to-peer (P2P) group chat and distributed file-sharing desktop/CLI system operating over pure IPv4 UDP (`SOCK_DGRAM`) on a reachable LAN. Every running instance acts simultaneously as client and server.

Two independent, wire-incompatible editions exist inside the repository:
1. **Python Edition (DBP v1 — Reference & PySide6 GUI):** Python 3.11+ standard library core with optional PySide6 Qt6 desktop GUI (`src/gui/app.py`) packaged as `python_release/DigitalBaithakPython.exe` (48.7 MB). Uses a **20-byte big-endian header** (`!BBHII8s`), 8-char uppercase hex peer IDs, message types `0x01`–`0x0C`, and a **1,200-byte LAN-safe chunk fragment datagram cap**.
2. **C11 Native Windows Edition (`digital_baithak_c/` — DB-17):** ISO C11 Win32 desktop GUI and `--cli` terminal mode compiled with CMake/MSVC/Winsock2/Windows CNG (`bcrypt`). Uses a **compact 8-byte big-endian header**, 1-byte numeric peer IDs (`0x01`–`0xFF`), message types `0x01`–`0x0D` (including `ID_ASSIGN 0x0C` and `CHAT_SYNC 0x0D`), and a ~58 MiB single-datagram manifest ceiling.

### 1.2 Stakeholders (EC-360 Week 5 Slide 8)

| Stakeholder | Role / Interest | Primary Concerns |
| :--- | :--- | :--- |
| **LAN End Users / Demo Participants** | Operate peers to chat, DM, share & download files | Ease of setup, chat order, fast downloads, crash recovery |
| **Course Instructor / Evaluators** | Dr. Ali Saeed Khan (SE) & CN CEP Lab Evaluators | Serverless compliance, protocol rigor, SE artifacts, live 4-peer demo |
| **Development Team (4 Leads)** | Hassan, Hamza I., M. Soban, Hamza M. | Clean module boundaries, testability, Git traceability |
| **QA / Automated CI** | GitHub Actions (`pytest`) & CTest suite | Verifiable Acceptance Criteria, zero regressions |
| **Host OS / Network Admin** | Windows Firewall & Wi-Fi subnet policies | Predictable UDP port usage (9001–9010), no unsafe relays |

---

## 2. Wire Protocol Contracts (Summary)

### 2.1 Python DBP v1 (`!BBHII8s` — 20-Byte Big-Endian Header)
- Fields: `magic=0xDB` (1B), `version=0x01` (1B), `msg_type` (2B uint16), `seq_num` (4B uint32), `payload_len` (4B uint32), `sender_id` (8B ASCII hex).
- Messages: `JOIN (0x01)`, `PEER_LIST (0x02)`, `HEARTBEAT (0x03)`, `LEAVE (0x04)`, `CHAT_MSG (0x05)`, `ACK (0x06)`, `FILE_ANNOUNCE (0x07)`, `CHUNK_STORE (0x08)`, `CHUNK_REQUEST (0x09)`, `CHUNK_DATA (0x0A)`, `PRIVATE_MSG (0x0B)`, `TRANSFER_STATUS (0x0C)`.
- Chunking: `CHUNK_SIZE = 65,536 B`; 100-byte binary fragment envelope; `MAX_UDP_DATAGRAM_SIZE = 1,200 B` (max 1,080 data bytes/fragment, 61 fragments/chunk).
- Timers: `HEARTBEAT_INTERVAL = 2.0 s`, `PEER_TIMEOUT = 6.0 s`, `ACK_TIMEOUT = 0.25 s`, `MAX_RETRIES = 8`.

### 2.2 C11 Native Wire Format (8-Byte Big-Endian Header)
- Fields: `magic=0xDB` (1B), `version=0x01` (1B), `msg_type` (1B), `sender_id` (1B numeric, `0x00`=unassigned, `0x01`–`0xFF` up to 255 peers), `sequence` (2B uint16), `payload_len` (2B uint16).
- Additional messages: `DB_ID_ASSIGN (0x0C)`, `DB_CHAT_SYNC (0x0D)`. Max datagram `60,000 B` (2 fragments/chunk at 59,892 data bytes).

---

## 3. Functional Requirements (`FR-01` – `FR-10`)

- **FR-01 — Serverless Peer Discovery & Membership:** Discover peers via LAN UDP broadcast (`255.255.255.255`) or optional `--bootstrap HOST:PORT`; exchange `PEER_LIST`; maintain thread-safe `PeerTable`; send periodic heartbeats (2.0 s); expire silent peers (6.0 s) and process explicit `LEAVE`. Bootstrap peer is not required after joining.
- **FR-02 — Ordered Reliable Group Chat & Private DMs:** Broadcast `CHAT_MSG` reliably to active peers; enforce per-sender FIFO delivery via hold-back queue with zero duplicates; initialize late-joining peers from first seen sequence (or C11 `CHAT_SYNC`); deliver `PRIVATE_MSG` (`0x0B`) strictly to its target peer ID.
- **FR-03 — Custom Reliable UDP ARQ:** Track unacknowledged sequence numbers per destination; retransmit after `ACK_TIMEOUT = 0.25 s` up to `MAX_RETRIES = 8`; suppress duplicate delivery while re-ACKing duplicates; validate headers/lengths and drop malformed datagrams before dispatch.
- **FR-04 — Distributed Chunk Storage (`R >= 2` / 2-Peer Exception):** Split files into 64 KiB chunks hashed with SHA-256 (`file_id` = whole-file SHA-256); place **2 distinct replicas per chunk** with 3+ peers (4 for demo) with no single peer holding 100%; support **two-peer mode** with 1 balanced copy per chunk while both stay online.
- **FR-05 — Join-Time Sync, Rebalancing & Cleanup:** Sync active manifests and rebalance chunk placement when peers join; roll back local partial manifests/chunks if a share fails so retries succeed; reset session chunk/manifest state in C11 when the final remote peer leaves without deleting user source files.
- **FR-06 — Parallel Multi-Source Download & Integrity:** Request distinct chunks concurrently across multiple holders (including local peer when holding a chunk) using bounded worker pool; verify per-chunk SHA-256 and whole-file SHA-256 before reporting completion.
- **FR-07 — Mid-Download Fault Tolerance & Auto Re-Replication:** On peer crash, leave, or request timeout, blacklist failed source for the active transfer, reassign unfinished chunks to surviving replicas without re-fetching verified chunks, and re-replicate under-replicated chunks back to `R >= 2` when peers allow.
- **FR-08 — PySide6 Desktop GUI & Standalone Windows EXE:** Provide desktop window wrapping `PeerCLI` via Qt signals and `QThreadPool` workers (peer roster, group/direct chat, announced files, share/download pickers), setup dialog when launched without `--name`, writable default folder `~/DigitalBaithak/shared/peer_<port>`, and one-file PyInstaller EXE (`python_release/DigitalBaithakPython.exe`).
- **FR-09 — Transfer Progress & Delivery Feedback:** Broadcast best-effort `TRANSFER_STATUS` (`0x0C`) upload events (`uploading`, `retrying`, `completed`, `failed`), display GUI upload progress bar/status label, wait for chat ACKs on background tasks, warn on unacknowledged peers, and block group sends when zero active peers exist.
- **FR-10 — Native C11 Win32 GUI & `--cli` Terminal Edition:** Provide standalone native Windows executable supporting animated fireside Win32 GUI, drag-and-drop file sharing, automatic Windows Firewall local-subnet UDP setup (`--allow-network`), and interactive `--cli` terminal mode with identical command parity.

---

## 4. Non-Functional Requirements (`NFR-01` – `NFR-06`, Quantified Metrics)

| ID | Quality Attribute | Metric / Target | Verification Evidence |
| :--- | :--- | :--- | :--- |
| **NFR-01** | Performance & Latency | Discovery visible in `<= 2.0 s`; healthy chat `<= 500 ms` (measured 0.25 ms loopback @ 0% loss, 60.43 ms @ 20% loss); multi-source throughput scales near-linearly (1.98x @ 2 sources modeled) | `BENCHMARKS.md`, `test_discovery.c` (0.70 s) |
| **NFR-02** | Integrity & Reliability | 100% SHA-256 verification per chunk and complete file; 0 duplicate chat deliveries; 100% delivery at 0–20% simulated packet loss (30/30 messages) | `test_chat_ordering.py`, `test_distributed_storage.py`, `BENCHMARKS.md` |
| **NFR-03** | Availability & Fault Tolerance | Survives crash of any 1 replica holder in `>= 3`-peer swarm; modeled recovery wakeup 15.63 ms median (p95 15.88 ms); chat stays responsive during file transfers | `test_fault_tolerant_download.py`, `test_transfer.c` (13.38 s) |
| **NFR-04** | Usability | Zero-terminal double-click EXEs with first-run setup dialog/name prompt; clear delivery warnings & upload progress bar; TTY ANSI redraw in CLI | Visual EXE check, `test_python_gui.py`, `test_transfer_status.py` |
| **NFR-05** | Portability & Maintainability | Core Python runtime uses stdlib only (3.11+); C11 builds on VS 2026 / VS 2022 / Zig; modular packages with typed Protocols; 64 pytest + 6 CTest automated checks | GitHub Actions CI, `CMakeLists.txt`, `pytest -q` |
| **NFR-06** | Security & Safety | Strict header/length validation before allocation; no raw `eval`/untrusted deserialization; writable user-profile defaults prevent `[WinError 5]` | `test_protocol_and_discovery.py`, `test_protocol.c` |

---

## 5. Constraints (EC-360 Week 5 Slide 19)

- **Economic:** Zero cloud hosting or paid API cost; free-tier GitHub, GitHub Actions, ClickUp, Python, Conda, and Visual Studio Community.
- **Technological:** Pure IPv4 UDP over reachable LAN (no central server, no relay, no NAT traversal, no TCP fallback, no congestion control). C11 single-datagram manifest caps practical files at ~58 MiB.
- **Regulatory & Ethical:** Academic open-source submission (`LICENSE`); no personal data transmitted to third-party servers; unencrypted LAN educational scope clearly disclosed (no GDPR/HIPAA medical/PII processing claims).

---

## 6. INVEST User Stories & Given–When–Then Acceptance Criteria

- **US-01 (EP-01, FR-01):** *As a peer user, I want to discover and join a LAN group without a central server.* — **Given** UDP port + LAN/bootstrap, **when** `JOIN` is sent, **then** active peers return `PEER_LIST` within 2 s and bootstrap is no longer needed.
- **US-02 (EP-01, FR-01, FR-05):** *As a newcomer, I want heartbeats and join-time manifest sync so I know who is online and hold a fair chunk share.* — **Given** an active swarm with a manifest, **when** I join, **then** I receive `FILE_ANNOUNCE` + assigned `CHUNK_STORE` and verify hashes.
- **US-03 (EP-02, FR-02, FR-03):** *As a group member, I want out-of-order and lost chat messages delivered in sender FIFO order exactly once.* — **Given** sequences 4, 2, 1, 3 (plus dup 2), **when** processed, **then** 1, 2, 3, 4 are delivered once each.
- **US-04 (EP-02, FR-02):** *As a peer user, I want to send a private 1-to-1 DM.* — **Given** an active target `peer_id`, **when** `/dm` is sent, **then** only the addressed peer displays it.
- **US-05 (EP-03, FR-04):** *As a file owner, I want shared files split into 64 KiB SHA-256 chunks with `R >= 2` across distinct peers.* — **Given** 3+ peers and a >=2 MiB file, **when** shared, **then** every chunk has 2 distinct holders and no peer holds 100%.
- **US-06 (EP-03, FR-04, FR-05):** *As a file owner, I want interrupted uploads to replan or roll back cleanly so I can retry.* — **Given** a holder disconnects mid-share, **when** ACKs fail, **then** the sender replans or discards the incomplete manifest without deleting existing files.
- **US-07 (EP-04, FR-06):** *As a downloader, I want parallel multi-source downloads verified by SHA-256.* — **Given** 2+ holders, **when** I download, **then** distinct chunks fetch in parallel, hash mismatches retry, and final SHA-256 matches.
- **US-08 (EP-04, FR-07):** *As a downloader, I want automatic failover if a source crashes mid-download.* — **Given** a replica dies with unfinished chunks, **when** heartbeat timeout/leave fires, **then** unfinished chunks retry surviving replicas and under-replicated chunks re-replicate.
- **US-09 (EP-05, FR-01–07):** *As a terminal user, I want clean CLI commands (`/peers`, `/status`, `/share`, `/files`, `/download`, `/dm`, `/leave`).* — **Given** incoming traffic, **when** typing, **then** ANSI redraw keeps input usable.
- **US-10 (EP-05, FR-08):** *As a Windows user, I want a double-clickable Python GUI EXE needing no Python install.* — **Given** a fresh Windows PC, **when** I launch `DigitalBaithakPython.exe`, **then** the setup dialog defaults to `~/DigitalBaithak/shared/peer_<port>` and connects.
- **US-11 (EP-05, FR-09):** *As a GUI user, I want live upload progress and chat ACK warnings.* — **Given** an active upload or failed send, **when** events occur, **then** the progress bar updates via `TRANSFER_STATUS` and unacked peers are warned.
- **US-12 (EP-05, FR-10):** *As a Windows user, I want a lightweight native C11 fireside GUI and `--cli` mode.* — **Given** `DigitalBaithak.exe`, **when** launched directly or with `--cli`, **then** peers discover, chat, and share chunks with CNG SHA-256 verification.

---

## 7. Requirements Traceability Matrix (RTM)

| Req ID | Story / Epic | Implementing Module(s) | Diagram(s) | Automated Test(s) | PR / Commit |
| :--- | :--- | :--- | :--- | :--- | :--- |
| FR-01 | US-01, US-02 (EP-01) | `src/membership/*`, `membership.c` | `01`, `02`, `06`, `08`, `12` | `test_protocol_and_discovery.py`, `test_discovery.c` | PR #13, #17, DB-17 |
| FR-02 | US-03, US-04 (EP-02) | `src/chat/*`, `chat.c` | `01`, `06`, `09` | `test_chat_ordering.py`, `test_network.c` | PR #11, #14, #20, #24, #37 |
| FR-03 | US-03 (EP-02) | `src/protocol/*`, `protocol.c`, `transport.c` | `03`, `06`, `10` | `test_protocol_and_discovery.py`, `test_protocol.c` | PR #1, #5, #9, #29, `678563e` |
| FR-04 | US-05 (EP-03) | `src/storage/*`, `storage.c` | `01`, `04`, `05`, `07` | `test_distributed_storage.py`, `test_two_peer_file.c` | PR #12, #16, #18, #27, #36 |
| FR-05 | US-02, US-06 (EP-03) | `replica_manager.py`, `storage.c` | `02`, `07`, `09` | `test_distributed_storage.py`, `test_transfer.c` | PR #22, #31, `d33e677`, `678563e` |
| FR-06 | US-07 (EP-04) | `downloader.py`, `storage.c` | `04`, `07`, `08` | `test_fault_tolerant_download.py`, `test_cli_download_registry.py` | PR #10, #28, `9b3134c` |
| FR-07 | US-08 (EP-04) | `fault_handler.py`, `storage.c` | `07`, `08`, `09` | `test_fault_tolerant_download.py`, `test_transfer.c` | PR #15, #19, #23 |
| FR-08 | US-10 (EP-05) | `src/gui/app.py`, `build_python_gui.ps1` | `03`, `10`, `11`, `13` | `test_python_gui.py` | `697041d`, `bde43a2`, `4d9e257`, PR #38 |
| FR-09 | US-11 (EP-05) | `src/gui/app.py`, `src/cli/app.py` | `01`, `07` | `test_transfer_status.py`, `test_chat_ordering.py` | PR #37 (`e0a3647`) |
| FR-10 | US-12 (EP-05) | `digital_baithak_c/src/*` | `11`, `c_01`–`c_03` | All 6 CTest targets | `e174765`, PR #36, `678563e` |
