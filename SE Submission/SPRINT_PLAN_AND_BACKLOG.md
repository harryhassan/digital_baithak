# Agile Scrum Sprint Plan, Backlog & WSJF Prioritization — Digital Baithak

**Course:** EC-360 Software Engineering (Week 3 Agile Scrum & Week 5 Backlog Engineering)  
**Project Management Tool:** ClickUp (Workspace `1100330000019863`, Space `Digital Baithak (CN + SE Project)`, List `Sprint 1 (Nov 28 – Dec 6)`)  
**Version Control Integration:** GitHub (`harryhassan/digital_baithak`, branch protection on `main`, PRs linked to ClickUp `DB-XX`)  
**Updated:** 2026-12-20

---

## 1. Scrum Team & Role Rotation

| Sprint | Window | Product Owner (PO) | Scrum Master (SM) | Development Team Focus |
| :--- | :--- | :--- | :--- | :--- |
| **Sprint 0** (Runway) | Nov 28 (Day 1 AM) | Hassan Ali | Hassan Ali | Repo setup, ClickUp board, CI pipeline, SRS, 4+1 Arch baseline |
| **Sprint 1** (`DB-01`–`DB-16`) | Nov 28 – Dec 6 (9 Days) | Hassan Ali | Hamza Imran | Python DBP v1 CLI, ARQ, chat, `R>=2` storage, multi-source failover, benchmarks |
| **Sprint 2** (`DB-17` + GUI) | Dec 8 – Dec 20 | M. Soban Hussain | Hamza Mudassir | Native C11 Win32 GUI/CLI, PySide6 GUI/EXEs, `TRANSFER_STATUS`, SE Submission |

All four members rotated responsibilities between specification, implementation, testing, code review, and integration across Sprints 0–2.

### Scrum Ceremonies Practiced
- **Sprint Planning:** Pulled DoR-ready user stories from Product Backlog into Sprint Backlog with explicit Sprint Goal and task ownership matrix (`README.md`).
- **Daily Scrum (~15 min):** Asynchronous WhatsApp/ClickUp stand-ups covering completed PRs, today's `DB-XX` target, and blockers (e.g., UDP loopback/firewall, MSVC header issues).
- **Sprint Review:** Live local demo (`scripts/demo_4_peers.py` for Sprint 1; PySide6/Win32 GUI & EXE visual checks for Sprint 2).
- **Sprint Retrospective:**
  - *Went well:* Strict directory isolation produced near-zero merge conflicts across 38 PRs; CI `pytest` caught regressions immediately.
  - *Went wrong:* MinGW-built C binary failed peer discovery (reverted cleanly); relative `shared/` failed when launching packaged EXE from read-only folders.
  - *Action taken:* Standardize C builds on VS 2026 MSVC (`6/6` CTest Debug & Release); default packaged Python EXE folder to `~/DigitalBaithak/shared/peer_<port>`.

---

## 2. Epics, Product Backlog & WSJF Prioritization (Week 5 Steps 1–6)

Estimation uses **Planning Poker (Fibonacci Story Points: 1, 2, 3, 5, 8, 13)** combining complexity, effort, and uncertainty. Priority uses **MoSCoW** and **WSJF = Business Value / Story Points**.

| ID | Epic | User Story Summary | MoSCoW | Biz Val | SP | WSJF | Sprint |
| :--- | :--- | :--- | :--- | ---: | ---: | ---: | :--- |
| **US-01** | EP-01 Membership | Serverless LAN broadcast & bootstrap `JOIN` / `PEER_LIST` | Must | 45 | 5 | **9.0** | Sprint 1 |
| **US-03** | EP-02 Messaging | Ordered reliable group chat (ARQ + per-sender FIFO) | Must | 45 | 8 | **5.6** | Sprint 1 |
| **US-02** | EP-01 Membership | Heartbeat liveness, departure events & join-time sync | Must | 38 | 5 | **7.6** | Sprint 1 |
| **US-05** | EP-03 Storage | 64 KiB chunking, SHA-256 manifests & `R >= 2` striping | Must | 42 | 8 | **5.3** | Sprint 1 |
| **US-07** | EP-04 Transfer | Parallel multi-source chunk download (`>= 2` peers) | Must | 40 | 8 | **5.0** | Sprint 1 |
| **US-08** | EP-04 Transfer | Mid-download crash failover & auto re-replication | Must | 40 | 8 | **5.0** | Sprint 1 |
| **US-09** | EP-05 UX & Apps | Interactive CLI (`/peers`, `/share`, `/download`, `/status`) | Must | 30 | 8 | **3.8** | Sprint 1 |
| **US-04** | EP-02 Messaging | Bonus private 1-to-1 `PRIVATE_MSG` (`0x0B`) | Should | 20 | 5 | **4.0** | Sprint 1 |
| **US-06** | EP-03 Storage | Interrupted upload replan, rollback & tiny-file fix | Should | 28 | 5 | **5.6** | Sprint 2 |
| **US-11** | EP-05 UX & Apps | `TRANSFER_STATUS` (`0x0C`) progress bar & ACK warnings | Should | 24 | 5 | **4.8** | Sprint 2 |
| **US-10** | EP-05 UX & Apps | PySide6 desktop GUI & standalone Windows EXE | Could | 32 | 8 | **4.0** | Sprint 2 |
| **US-12** | EP-05 UX & Apps | Native C11 Win32 fireside GUI, `--cli` & CTest (`DB-17`) | Could | 36 | 13 | **2.8** | Sprint 2 |

*(Excluded / Won't Have for current scope: Internet-wide NAT traversal/STUN relay, TLS/E2EE peer auth, TCP congestion control, central database.)*

---

## 3. Definition of Ready (DoR) vs. Definition of Done (DoD)

| Aspect | Definition of Ready (DoR — Input Gate) | Definition of Done (DoD — Output Gate) |
| :--- | :--- | :--- |
| **Purpose** | Ensures story is clear, feasible & estimable before Sprint Planning | Ensures shipped increment meets consistent quality |
| **Checklist** | 1. INVEST-compliant user story format<br/>2. Testable Given–When–Then Acceptance Criteria (incl. NFRs)<br/>3. Estimated with Fibonacci Story Points<br/>4. Prioritized (MoSCoW / WSJF)<br/>5. Owning module & dependencies identified | 1. Implemented inside assigned directory boundaries<br/>2. Unit/integration tests cover normal + loss/failure paths<br/>3. `pytest -q` (and/or `ctest`) passes locally & in CI<br/>4. Docs, protocol spec & UML diagrams updated<br/>5. Reviewed via PR & ClickUp `DB-XX` linked / set to `done` |

---

## 4. Sprint 1 Backlog, Daily Burndown & Velocity (`DB-01` – `DB-16`, 68 SP)

**Sprint 1 Goal:** Deliver a working, verified serverless 4-peer Python UDP chat and fault-tolerant `R >= 2` distributed file-sharing CLI with complete SE & CN documentation.

| Task | Owner | Deliverable Summary | SP | PR(s) | Status |
| :--- | :--- | :--- | ---: | :--- | :--- |
| `DB-01` | Hassan Ali | Repo setup, ClickUp, `constants.py`, socket hardening | 5 | #1, #29 | `done` |
| `DB-02` | Hassan Ali | 20B big-endian `Packet` codec (`!BBHII8s`) | 3 | #5 | `done` |
| `DB-03` | Hassan Ali | `ReliableUDPSocket` ARQ (ACK, retry, dedup) | 5 | #9 | `done` |
| `DB-04` | Hassan Ali | `PeerTable`, `PeerDiscovery`, `HeartbeatMonitor` | 5 | #13, #17 | `done` |
| `DB-05` | Hassan Ali | ADR-001, ADR-002, Sequence & Deployment diagrams | 3 | #21, #25 | `done` |
| `DB-06` | Hamza Imran | `SRS.md`, Use Case & Activity diagrams | 3 | #3, #7 | `done` |
| `DB-07` | Hamza Imran | `SenderFIFOQueue`, ordering tests & ADR-003 | 5 | #11, #14 | `done` |
| `DB-08` | Hamza Imran | Group `ChatManager` + `PRIVATE_MSG` (`0x0B`) | 5 | #20, #24 | `done` |
| `DB-09` | Hamza Imran | Interactive `PeerCLI`, ANSI redraw, `/status` & fix | 5 | #26, #30, #33 | `done` |
| `DB-10` | M. Soban Hussain | 4+1 Architecture View, Class & State diagrams | 3 | #4, #6 | `done` |
| `DB-11` | M. Soban Hussain | 64 KiB `FileChunker` & SHA-256 verifier | 3 | #12 | `done` |
| `DB-12` | M. Soban Hussain | `ManifestRegistry`, `ReplicaManager` (`R>=2`), ADR-004 | 5 | #16, #18 | `done` |
| `DB-13` | M. Soban Hussain | Join rebalancing, 2 MB+ seeding & storage tests | 5 | #22, #27, #31 | `done` |
| `DB-14` | Hamza Mudassir | GitHub Actions CI & `PROTOCOL_SPEC.md` | 3 | #2, #8 | `done` |
| `DB-15` | Hamza Mudassir | Parallel `MultiSourceDownloader` (`>=2` sources) | 5 | #10 | `done` |
| `DB-16` | Hamza Mudassir | `DownloadFaultHandler`, re-rep, demo & `BENCHMARKS.md` | 5 | #15, #19, #23, #28, #32 | `done` |
| **Total** | **All 4 Leads** | **51/51 pytest passing + `demo_4_peers.py` verified** | **68** | **#1–#33** | **100% DONE** |

### Sprint 1 Burndown (See `diagrams/png/14_sprint_burndown.png`)

| Day | Start | D1 (Nov 28) | D2 (Nov 29) | D3 (Nov 30) | D4 (Dec 1) | D5 (Dec 2) | D6 (Dec 3) | D7 (Dec 3) | D8 (Dec 3) | D9 (Dec 6) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Ideal SP** | 68 | 60 | 53 | 45 | 38 | 30 | 23 | 15 | 8 | 0 |
| **Actual SP** | 68 | 60 | 52 | 40 | 29 | 20 | 12 | 5 | 0 | 0 |

---

## 5. Sprint 2 Backlog & Overall Velocity (`DB-17`, PR #34–#38, 34 SP)

**Sprint 2 Goal:** Deliver native Windows C11 GUI/CLI app, Python PySide6 GUI & standalone EXEs, hardened reliability (`TRANSFER_STATUS`, ACK warnings, rollback), and complete SE/CN submission packages.

| Item | Owner(s) | Deliverable Summary | SP | PR / Commit | Status |
| :--- | :--- | :--- | ---: | :--- | :--- |
| `DB-17` | M. Soban, Hamza M., Hassan | C11 Win32 fireside GUI, 8B proto, CNG SHA-256, format, PR #36 | 13 | `e174765`, `02b8902` | `done` |
| C Fixes | Hassan Ali | Share-retry rollback, MSVC `malloc` `<stdlib.h>`, session reset, VS 2026 | 5 | `d33e677`, `678563e` | `done` |
| Py GUI/EXE | Hassan Ali | PySide6 GUI, 1200B frag cap, 2-peer mode, writable home default | 8 | `4b6db3d` | `done` |
| Reliability | Hassan Ali | Background chat ACKs, late-join FIFO, `TRANSFER_STATUS` (`0x0C`), rollback | 5 | PR #37 (`e0a3647`) | `done` |
| Release/SE | Hassan Ali | Tracked Python EXE (`python_release/`), C `--cli` docs, SE Submission v2.0 | 3 | PR #38 (`e29df53`) | `done` |
| **Total** | **All 4 Leads** | **64/64 Python pytest + 6/6 CTest (Debug & Release)** | **34** | **#34–#38** | **100% DONE** |

- **Velocity Summary:** Sprint 1 = **68 SP**; Sprint 2 = **34 SP**; Average Velocity = **51 SP / sprint** (Total delivered: **102 SP**).
