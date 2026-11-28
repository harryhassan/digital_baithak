# Daily AI Agent Execution Guide — Hamza Imran (`@HmzIrn`)

**Role:** Lead 2 — Ordered Group Chat, Bonus 1-to-1 Messaging, Interactive CLI & SE Requirements  
**Allowed Paths:** `src/chat/`, `src/cli/`, `docs/se/SRS.md`, `docs/se/ADR/ADR-003.md`, `docs/se/diagrams/use_case.mmd`, `docs/se/diagrams/activity_chat_join.mmd`, `tests/test_chat_ordering.py`

---

## Daily Copy-Paste Prompt for Antigravity
> *"Read `AGENTS.md`, `README.md`, `docs/members/README_HAMZA_IMRAN.md`, and `docs/owner/CLICKUP_MAP.md`. Execute today's scheduled tasks strictly within my allowed file paths. Sync `main`, create the day's feature branch, write clean type-hinted Python 3.11+ code/diagrams/tests, run `pytest -v`, commit with `[DB-XX]`, push, open a Pull Request via `gh pr create`, and update my ClickUp task (`DB-XX`) with the PR link and status `IN REVIEW`."*

---

## Detailed Day-by-Day Plan (Nov 28 – Dec 6, 2026)

### Day 1 — Saturday, Nov 28, 2026 (`[DB-06]`)
* **Branch:** `feature/DB-06-srs-and-user-stories`
* **Detailed Implementation:**
  1. Create `docs/se/SRS.md` documenting:
     * System scope & architecture overview (serverless UDP P2P).
     * Functional Requirements (`FR-01` Peer Discovery & Membership, `FR-02` Ordered Reliable Group Chat, `FR-03` Custom ARQ over UDP, `FR-04` Distributed $R \ge 2$ Chunk Storage, `FR-05` Join-Time File Sync, `FR-06` Parallel Multi-Source Download, `FR-07` Mid-Download Fault Tolerance).
     * Non-Functional Requirements (latency, SHA-256 integrity, concurrency).
     * Scrum User Stories with Given/When/Then Acceptance Criteria and Definition of Done (DoD).
* **Commit:** `[DB-06] docs: write SRS with functional requirements and Scrum acceptance criteria`

### Day 2 — Sunday, Nov 29, 2026 (`[DB-06]`)
* **Branch:** `feature/DB-06-use-case-and-activity-diagrams`
* **Detailed Implementation:**
  1. Create `docs/se/diagrams/use_case.mmd` (Mermaid Use Case diagram showing `Peer User` and `Remote Peer` actors, `Join P2P Group`, `Send Ordered Group Message`, `Send Private DM`, `Share 2MB+ File`, `Multi-Source Download`, and `Failover to Replica` with `<<include>>` and `<<extend>>` relationships).
  2. Create `docs/se/diagrams/activity_chat_join.mmd` (Mermaid Activity diagram with parallel fork/join lanes for peer join, heartbeat loop, and hold-back queue message ordering).
* **Commit:** `[DB-06] docs: add Mermaid Use Case and Activity diagrams`

### Day 3 — Monday, Nov 30, 2026 (`[DB-07]`)
* **Branch:** `feature/DB-07-fifo-holdback-queue`
* **Detailed Implementation:**
  1. Create `src/chat/holdback_queue.py` (`SenderFIFOQueue`):
     * Maintains `next_expected_seq: dict[str, int]` and `holdback_buffer: dict[str, dict[int, dict]]` per `sender_id`.
     * When `msg_seq == expected`: delivers message immediately, increments `expected`, and drains any consecutive buffered messages (`expected + 1, expected + 2, ...`).
     * When `msg_seq > expected`: buffers message until missing gap arrives.
     * When `msg_seq < expected`: drops duplicate message silently.
* **Commit:** `[DB-07] feat: implement per-sender FIFO hold-back queue for ordered delivery`

### Day 4 — Tuesday, Dec 1, 2026 (`[DB-07]`)
* **Branch:** `feature/DB-07-chat-ordering-tests`
* **Detailed Implementation:**
  1. Create `tests/test_chat_ordering.py` verifying out-of-order arrival (`seq 4, 2, 1, 3`), duplicate injection (`seq 2, 2`), and multi-sender interleaving all deliver in exact per-sender order with zero duplicates.
  2. Create `docs/se/ADR/ADR-003.md` explaining why per-sender sequence hold-back queues were selected over Lamport/Vector clocks for low-latency group chat (WP2 trade-off).
* **Commit:** `[DB-07] test: add out-of-order and duplicate chat delivery tests and ADR-003`

### Day 5 — Wednesday, Dec 2, 2026 (`[DB-08]`)
* **Branch:** `feature/DB-08-group-chat-manager`
* **Detailed Implementation:**
  1. Create `src/chat/chat_manager.py` (`ChatManager`):
     * Assigns monotonic `chat_seq` per outgoing message.
     * Broadcasts `CHAT_MSG` (`0x05`) via `ReliableUDPSocket.send_reliable()` to every active peer in `PeerTable`.
     * Passes incoming `CHAT_MSG` packets through `SenderFIFOQueue`, stores ordered history, and invokes `on_message_delivered` UI callback.
* **Commit:** `[DB-08] feat: implement decentralized group chat manager over reliable UDP`

### Day 6 — Thursday, Dec 3, 2026 (`[DB-08]`)
* **Branch:** `feature/DB-08-private-messaging-bonus`
* **Detailed Implementation:**
  1. Extend `src/chat/chat_manager.py` to handle `PRIVATE_MSG` (`0x0B`) for direct 1-to-1 encrypted/private peer messaging (`/dm <peer_id> <message>`).
  2. Add unit tests in `tests/test_chat_ordering.py` verifying group messages reach all peers while `PRIVATE_MSG` only delivers to the target `peer_id`.
* **Commit:** `[DB-08] feat: add direct 1-to-1 private messaging support`

### Day 7 — Friday, Dec 4, 2026 (`[DB-09]`)
* **Branch:** `feature/DB-09-interactive-cli`
* **Detailed Implementation:**
  1. Create `src/cli/commands.py` and `src/cli/app.py` (`PeerCLI`) wiring together `ReliableUDPSocket`, `PeerDiscovery`, `HeartbeatMonitor`, `ChatManager`, `ReplicaManager`, and `MultiSourceDownloader` with CLI flags `--port`, `--name`, `--bootstrap`, and `--shared-dir`.
  2. Support interactive commands:
     * `/peers` — display active peers table
     * `/share <filepath>` — chunk & replicate a file ($\ge 2\text{ MB}$)
     * `/files` — display available group files and chunk replica counts
     * `/download <file_id> <dest_path>` — run parallel multi-source download
     * `/dm <peer_id> <text>` — send 1-to-1 private message
     * `/leave` — broadcast `LEAVE` (`0x04`) and exit cleanly
     * Any other text — broadcast to group chat
* **Commit:** `[DB-09] feat: build interactive peer CLI for chat, file sharing, and downloads`

### Day 8 — Saturday, Dec 5, 2026 (`[DB-09]`)
* **Branch:** `feature/DB-09-cli-polish`
* **Detailed Implementation:**
  1. Add thread-safe terminal printing (`\r\033[K` line redraw) and `/help` + `/status` commands so background incoming chats and chunk download progress logs display cleanly without scrambling user input.
* **Commit:** `[DB-09] style: polish concurrent terminal prompt output and help commands`

### Day 9 — Sunday, Dec 6, 2026 (`[DB-09]`)
* **Final Demo Prep:** Test running 4 terminals side-by-side (`--port 9001` through `9004`) and verify `/peers`, `/files`, `/download`, and mid-download `Ctrl+C` peer termination.