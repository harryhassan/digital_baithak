# Digital Baithak — SE Submission Package (v2.0)

Complete Software Engineering (EC-360, Dr. Ali Saeed Khan, Fall 2026) submission package for **Digital Baithak** (Serverless Multi-Party UDP P2P Chat & Distributed File Sharing).

**Repository:** https://github.com/harryhassan/digital_baithak (`main` @ `e29df53`)  
**Team:** Hassan Ali (`@harryhassan`), Hamza Imran (`@HmzIrn`), M. Soban Hussain (`@M-Soban-Hussain`), Hamza Mudassir (`@hamzamudassir`)  
**Updated:** 2026-12-20

---

## Primary Submission Reports
- [`Digital_Baithak_SE_Submission_Report.docx`](Digital_Baithak_SE_Submission_Report.docx) — **Complete 8-Chapter Word Submission Report** aligned to EC-360 Weeks 1–11 + Cloud-Native SE, embedding all 20 rendered PNG diagrams & benchmark charts.
- [`Digital_Baithak_SRS_IEEE830.pdf`](Digital_Baithak_SRS_IEEE830.pdf) — Original 11-page IEEE Std 830 / ISO 29148 SRS PDF baseline.

## Core Markdown Specifications
- [`SRS.md`](SRS.md) — Updated **SRS v2.0** (Stakeholders, `FR-01`–`FR-10`, quantified `NFR-01`–`NFR-06`, Constraints, 12 INVEST User Stories with Given–When–Then AC, full RTM).
- [`SPRINT_PLAN_AND_BACKLOG.md`](SPRINT_PLAN_AND_BACKLOG.md) — **Agile Scrum Sprint Plan** (Role Rotation, Ceremonies, Epics, Planning Poker, MoSCoW, **WSJF**, DoR vs. DoD, Sprint 0/1/2 Backlogs, Velocity & Burndown).
- [`ARCHITECTURE_4PLUS1.md`](ARCHITECTURE_4PLUS1.md) — **UP SAD / 4+1 Architecture v2.0** (Sprint 0 Runway, Pareto 80/20 NFR Tactics, Week 10 Architectural Patterns, Lec 10-A Cloud-Native Comparison, Week 11 OO Principles & 6 Design Patterns).
- [`CONFIGURATION_MANAGEMENT_AND_ETHICS.md`](CONFIGURATION_MANAGEMENT_AND_ETHICS.md) — **Week 1/2/4 Coverage** (3 Pillars, 4 Pillars of AI-Augmented SE, Ethics, SDLC & Maintenance Categories, SCM Baselines, GitHub/ClickUp Traceability).

## Architecture Decision Records (`ADR/`)
- [`ADR-001.md`](ADR/ADR-001.md) — Custom Reliable UDP (DBP v1 ARQ) over TCP / Central Server
- [`ADR-002.md`](ADR/ADR-002.md) — Serverless LAN Broadcast + Optional Bootstrap Membership
- [`ADR-003.md`](ADR/ADR-003.md) — Per-Sender FIFO Hold-Back Queues for Group Chat
- [`ADR-004.md`](ADR/ADR-004.md) — 64 KiB Chunks & Replicated Striped Placement (`R >= 2`)
- [`ADR-005.md`](ADR/ADR-005.md) — Dual Implementation Strategy (Python DBP v1 vs. C11 8B Protocol)
- [`ADR-006.md`](ADR/ADR-006.md) — PySide6 GUI Wrapping `PeerCLI`, PyInstaller & 1,200 B LAN Fragments

## Diagrams — Mermaid Source (`.mmd`) & High-Res PNG (`.png`)

| # | Diagram | Mermaid Source | Rendered PNG |
| :--- | :--- | :--- | :--- |
| 01 | UML Use Case (`<<include>>` / `<<extend>>`) | [`01_use_case.mmd`](diagrams/se/01_use_case.mmd) | [`01_use_case.png`](diagrams/png/01_use_case.png) |
| 02 | UML Activity (Swimlanes & Fork/Join) | [`02_activity_join_chat.mmd`](diagrams/se/02_activity_join_chat.mmd) | [`02_activity_join_chat.png`](diagrams/png/02_activity_join_chat.png) |
| 03 | UML Package Diagram (Layered Tiers) | [`03_package_diagram.mmd`](diagrams/se/03_package_diagram.mmd) | [`03_package_diagram.png`](diagrams/png/03_package_diagram.png) |
| 04 | UML Class Diagram (Actual Codebase) | [`04_class_diagram.mmd`](diagrams/se/04_class_diagram.mmd) | [`04_class_diagram.png`](diagrams/png/04_class_diagram.png) |
| 05 | UML Object Diagram (4-Peer Snapshot) | [`05_object_diagram.mmd`](diagrams/se/05_object_diagram.mmd) | [`05_object_diagram.png`](diagrams/png/05_object_diagram.png) |
| 06 | UML Sequence: Join, Ordered Chat & DM | [`06_sequence_join_chat.mmd`](diagrams/se/06_sequence_join_chat.mmd) | [`06_sequence_join_chat.png`](diagrams/png/06_sequence_join_chat.png) |
| 07 | UML Sequence: File Share & Failover | [`07_sequence_file_failover.mmd`](diagrams/se/07_sequence_file_failover.mmd) | [`07_sequence_file_failover.png`](diagrams/png/07_sequence_file_failover.png) |
| 08 | UML State Machine: Peer & Chunk | [`08_state_peer_chunk.mmd`](diagrams/se/08_state_peer_chunk.mmd) | [`08_state_peer_chunk.png`](diagrams/png/08_state_peer_chunk.png) |
| 09 | UML Interaction Overview | [`09_interaction_overview.mmd`](diagrams/se/09_interaction_overview.mmd) | [`09_interaction_overview.png`](diagrams/png/09_interaction_overview.png) |
| 10 | UML Component Diagram (Interfaces) | [`10_component_diagram.mmd`](diagrams/se/10_component_diagram.mmd) | [`10_component_diagram.png`](diagrams/png/10_component_diagram.png) |
| 11 | UML Deployment Diagram (4 LAN Nodes) | [`11_deployment_diagram.mmd`](diagrams/se/11_deployment_diagram.mmd) | [`11_deployment_diagram.png`](diagrams/png/11_deployment_diagram.png) |
| 12 | C4 Context Diagram (Level 1) | [`12_c4_context.mmd`](diagrams/se/12_c4_context.mmd) | [`12_c4_context.png`](diagrams/png/12_c4_context.png) |
| 13 | C4 Container Diagram (Level 2) | [`13_c4_container.mmd`](diagrams/se/13_c4_container.mmd) | [`13_c4_container.png`](diagrams/png/13_c4_container.png) |
| 14 | Sprint 1 Story Points Burndown | [`14_sprint_burndown.mmd`](diagrams/se/14_sprint_burndown.mmd) | [`14_sprint_burndown.png`](diagrams/png/14_sprint_burndown.png) |
| C1 | C11 System Overview | [`system-overview.mmd`](diagrams/c_implementation/system-overview.mmd) | [`c_01_system_overview.png`](diagrams/png/c_01_system_overview.png) |
| C2 | C11 Peer Discovery & Chat | [`peer-discovery-chat.mmd`](diagrams/c_implementation/peer-discovery-chat.mmd) | [`c_02_peer_discovery_chat.png`](diagrams/png/c_02_peer_discovery_chat.png) |
| C3 | C11 File Sharing Flow | [`file-sharing.mmd`](diagrams/c_implementation/file-sharing.mmd) | [`c_03_file_sharing.png`](diagrams/png/c_03_file_sharing.png) |

## Project Management (`project_management/`)
- [`CLICKUP_MAP.md`](project_management/CLICKUP_MAP.md) — Sprint 1 ClickUp mapping (`DB-01`–`DB-16`).
- [`README_HASSAN_OWNER.md`](project_management/README_HASSAN_OWNER.md) — Project ownership & tracking overview.
