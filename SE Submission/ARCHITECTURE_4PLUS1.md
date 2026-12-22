# Software Architecture Document (SAD) — 4+1 Views, Patterns & Cloud-Native Analysis (v2.0)

**Course:** EC-360 Software Engineering (Weeks 6, 7, 9, 10, Lec 10-A & Week 11)  
**Standard:** Kruchten's 4+1 View Model + Unified Process (UP) SAD Template + C4 Model  
**Repository:** https://github.com/harryhassan/digital_baithak (`main` @ `e29df53`)  
**Updated:** 2026-12-20

---

## 1. Architectural Representation & Sprint 0 Runway (Week 9 Slides 5–7)

Rather than rigid Big Design Up Front (BDUF), Digital Baithak established a lightweight **Architectural Runway (Sprint 0)** on Nov 28, 2026 before coding Sprint 1 features:
- **Repository & CI Baseline:** GitHub repo, branch protection (`pytest` check required), ClickUp board (`DB-01`–`DB-16`).
- **Protocol & Data Baseline:** Fixed 20-byte DBP v1 header (`!BBHII8s`), `MsgType` enum, `CHUNK_SIZE = 65,536 B`, `R = 2`.
- **Modular Boundaries:** Strict directory ownership matrix preventing cross-package circular dependencies.
- **Evolutionary Safety:** Allowed Sprint 2 to add `TRANSFER_STATUS (0x0C)`, PySide6 GUI, and the C11 Win32 app (`DB-17`) without breaking Sprint 1 backend modules.

---

## 2. Pareto 80/20 Rule & NFR Architectural Tactics (Week 9 Slides 14–20)

Applying the **Pareto 80/20 Principle**, roughly 80% of reliability, throughput, and failure-recovery risk concentrates in **3 core subsystems (the Vital 20%)**:
1. **`ReliableUDPSocket` (`src/protocol/reliable_udp.py` / `transport.c`):** Handles all UDP I/O, ACKs, retries, deduplication, and `SIO_UDP_CONNRESET`.
2. **`ReplicaManager` (`src/storage/replica_manager.py` / `storage.c`):** Owns chunking, `R >= 2` placement, 1,200 B LAN fragmentation, replanning, and rollback.
3. **`MultiSourceDownloader` + `DownloadFaultHandler` (`src/transfer/`):** Drives parallel chunk fetching, SHA-256 verification, crash failover, and auto re-replication.

| NFR / Quality Attribute | Architectural Tactic Applied in Digital Baithak |
| :--- | :--- |
| **Performance** | Bounded 4-worker parallel download pool; concurrent non-blocking UDP recv thread; C11 native edition with 8-byte header (60% less overhead). |
| **Availability & Fault Tolerance** | Zero single point of failure (serverless P2P); `R >= 2` distinct replicas across 3+ peers; heartbeat timeout (`6.0 s`) + failover + auto re-replication. |
| **Reliability & Integrity** | Stop-and-wait ARQ (`250 ms`, `8` retries); `(sender_id, seq_num, msg_type)` dedup; per-chunk & whole-file SHA-256 verification. |
| **Maintainability** | Layered architecture; `typing.Protocol` interfaces; zero circular imports (event callbacks); modular 16-file Python & 11-module C11 layout. |
| **Security & Safety** | Header magic/version/length validation before buffer allocation; no `eval`/pickle; writable user-profile defaults; LAN firewall scoping (ports 9001–9010). |

---

## 3. Kruchten's 4+1 Architectural Views & Diagram Mapping

Every view maps directly to rendered `.mmd` + `.png` diagrams inside [`diagrams/`](diagrams/):

| 4+1 View | Stakeholder Focus | Digital Baithak Diagrams (`diagrams/se/`) |
| :--- | :--- | :--- |
| **Use Case View (+1)** | End users & evaluators — system scope & key scenarios | `01_use_case.png` (Use Case), `09_interaction_overview.png` (Interaction Overview) |
| **Logical View** | Architects & devs — packages, classes, objects | `03_package_diagram.png`, `04_class_diagram.png`, `05_object_diagram.png` |
| **Process View** | Concurrency, threads, messaging, failover, states | `02_activity_join_chat.png`, `06_sequence_join_chat.png`, `07_sequence_file_failover.png`, `08_state_peer_chunk.png` |
| **Implementation View** | Build, modules, interfaces, CM & dependencies | `10_component_diagram.png`, `13_c4_container.png` |
| **Deployment View** | Physical LAN nodes, ports, OS firewalls & storage | `11_deployment_diagram.png`, `12_c4_context.png`, `c_01`–`c_03` |

---

## 4. Architectural Patterns Evaluation (Week 10)

| Pattern (Week 10) | Used? | How Applied / Why Rejected in Digital Baithak |
| :--- | :--- | :--- |
| **Peer-to-Peer (P2P)** | **Yes (Core)** | Every node is both client and server; zero central broker or storage; direct UDP exchange after discovery. |
| **Layered Architecture** | **Yes (Core)** | Strict downward flow: UI (`gui`/`cli`) -> Subsystems (`chat`/`storage`/`transfer`/`membership`) -> Transport (`protocol`) -> OS UDP. |
| **Independent Databases (Repository)** | **Yes** | Each peer owns its private `PeerTable`, `ManifestRegistry`, and local chunk store; state integrates via protocol messages (`FILE_ANNOUNCE`, `CHUNK_STORE`), avoiding a single point of failure. |
| **Event-Driven (EDA / Pub-Sub)** | **Yes** | `HeartbeatMonitor` publishes `on_peer_left(id)` and `PeerDiscovery` publishes `on_peer_joined(id)`; GUI receives backend updates via Qt signals (`GuiSignals`). |
| **Pipe & Filter** | **Yes (CI + File)** | File pipeline: `Read -> 64 KiB Chunk -> SHA-256 Hash -> 1200B Fragment -> ARQ Send`. Also GitHub Actions CI (`checkout -> setup-python -> pytest`). |
| **MVC / MVVM Separation** | **Partial (UI)** | PySide6 GUI separates Model (`PeerCLI`/manifests), View (`QWidget` layout), and async Task Controller (`QThreadPool` + `GuiSignals`). |
| **Client-Server** | **Rejected** | Introduces central point of failure and violates the serverless CN/SE project requirement. |
| **Central Shared Repository** | **Rejected** | Violates decentralized storage requirement; creates single storage bottleneck. |

---

## 5. Cloud-Native SE Comparison (Lec 10-A)

Digital Baithak is intentionally a **LAN P2P desktop system**, not a cloud-hosted web platform, yet it shares core **Cloud-Native design principles**:

| Cloud-Native Principle (Lec 10-A) | Cloud Implementation | Digital Baithak Equivalent |
| :--- | :--- | :--- |
| **No Single Point of Failure / Resilience** | Multi-AZ replicas, Kubernetes self-healing | `R >= 2` cross-peer replicas; `DownloadFaultHandler` auto re-replication |
| **Horizontal Scaling** | Auto-scaling stateless Pods | Every joining peer adds chunk storage & parallel download sources |
| **Implementation Independence** | Polyglot microservices | Python DBP v1 (`src/`) and C11 (`digital_baithak_c/`) side-by-side |
| **Immutable Packaging & No Drift** | Docker / OCI images | PyInstaller one-file `DigitalBaithakPython.exe` & static Win32 `DigitalBaithak.exe` |
| **Automated CI / DevOps** | GitHub Actions / GitOps | `.github/workflows/ci.yml` enforcing `pytest` on every PR to `main` |
| **Trade-off / Difference** | Elastic cloud billing, TLS/SECaaS, DBaaS, K8s | Zero-cost LAN UDP, no cloud dependency, no NAT/TLS/congestion control |

---

## 6. OO Design Principles & 6 Software Design Patterns (Week 11)

### Core OO Principles Applied
1. **Protected Variations (PV):** Volatile details (UDP transport framing, GUI toolkit, OS SHA-256 backend) are isolated behind stable interfaces (`ReliableUDPSocket`, `typing.Protocol`, `db_sha256()`).
2. **Program to an Interface, Not an Implementation:** `src/storage/replica_manager.py`, `src/transfer/downloader.py`, and `src/transfer/fault_handler.py` depend on `typing.Protocol` contracts (`ReliableTransport`, `ManifestRegistry`, `ActivePeerTable`, `FileChunker`), allowing unit tests to inject fakes effortlessly.
3. **Favor Composition (`HAS-A`) over Inheritance (`IS-A`):** `PeerCLI` composes `PeerDiscovery`, `HeartbeatMonitor`, `ChatManager`, `ReplicaManager`, `MultiSourceDownloader`, and `DownloadFaultHandler`; `DigitalBaithakWindow` composes `PeerCLI` rather than subclassing it.

### Six Design Patterns Mapped to Digital Baithak Code

| Design Pattern | Category | Exact Class / File Location | Problem Solved |
| :--- | :--- | :--- | :--- |
| **Observer (Pub-Sub)** | Behavioral | `HeartbeatMonitor.subscribe_on_peer_left` (`src/membership/heartbeat.py`), `GuiSignals` (`src/gui/app.py`) | Decouples departure/packet events from `DownloadFaultHandler`, `ReplicaManager`, and Qt UI widgets (eliminates circular imports). |
| **Adapter** | Structural | `_PeerAwareManifestRegistry` & `_DownloaderChunker` (`src/cli/app.py`) | Bridges `ManifestRegistry`/`FileChunker` APIs to `MultiSourceDownloader`'s expected `Protocol` interface (incl. exposing local peer as a source). |
| **Facade** | Structural | `PeerCLI` (`src/cli/app.py`), `db_storage_*` (`digital_baithak_c/src/storage.c`) | Hides 6 cooperating subsystems behind a simple API (`share_file`, `download_file`, `send_message`) reused by both CLI and PySide6 GUI. |
| **Repository** | Architectural / Data | `ManifestRegistry` (`src/storage/manifest.py`), `PeerTable` (`src/membership/peer_table.py`) | Centralizes thread-safe lookup/mutation of manifests and active peers behind clean methods instead of leaking raw dicts. |
| **Command** | Behavioral | `CommandProcessor` (`src/cli/commands.py`), `command()` (`digital_baithak_c/src/main.c`) | Encapsulates `/help`, `/status`, `/peers`, `/share`, `/files`, `/download`, `/dm`, `/leave` parsing cleanly from terminal I/O. |
| **Strategy** | Behavioral | Placement policy in `ReplicaManager` (`src/storage/replica_manager.py`) & `storage.c` | Switches placement strategy based on active peer count: balanced 1-copy (2 peers) vs. `R = 2` distinct replicas (3+ peers). |

---

## 7. Architecture Decision Records (`ADR/`)

- [`ADR/ADR-001.md`](ADR/ADR-001.md) — Custom Reliable UDP (DBP v1 ARQ) over TCP or a central server.
- [`ADR/ADR-002.md`](ADR/ADR-002.md) — Serverless LAN broadcast + optional bootstrap hybrid membership.
- [`ADR/ADR-003.md`](ADR/ADR-003.md) — Per-sender FIFO hold-back queues over Lamport/vector clocks.
- [`ADR/ADR-004.md`](ADR/ADR-004.md) — 64 KiB chunks and replicated striped placement (`R >= 2`).
- [`ADR/ADR-005.md`](ADR/ADR-005.md) — Dual implementation strategy (Python DBP v1 vs. C11 compact 8B header).
- [`ADR/ADR-006.md`](ADR/ADR-006.md) — PySide6 GUI wrapping `PeerCLI`, PyInstaller packaging & 1,200 B LAN fragments.
