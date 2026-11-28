# Repo Owner & ClickUp Master Playbook — `digital_baithak`

**Owner:** Hassan Ali (`@harryhassan`)  
**Team Handles:** `@harryhassan`, `@HmzIrn`, `@M-Soban-Hussain`, `@hamzamudassir`  
**Timeline:** Saturday, Nov 28, 2026 – Sunday, Dec 6, 2026

---

## 1. Exact Order of Setup (Follow Step-by-Step Today)

### Step A — Put These 7 Markdown Files into `digital_baithak` & Push to `main`
1. Clone `https://github.com/harryhassan/digital_baithak.git` locally.
2. Place the 7 downloaded `.md` files at these exact paths:
   * `README.md`
   * `AGENTS.md`
   * `docs/owner/README_HASSAN_OWNER.md`
   * `docs/members/README_HASSAN_DEV.md`
   * `docs/members/README_HAMZA_IMRAN.md`
   * `docs/members/README_SOBAN.md`
   * `docs/members/README_HAMZA_MUDASSIR.md`
3. Create empty package folders (`src/protocol`, `src/membership`, `src/chat`, `src/storage`, `src/transfer`, `src/cli`, `tests`, `scripts`, `.github/workflows`, `docs/se/ADR`, `docs/se/diagrams`, `docs/cn_report`) with `__init__.py` files and push to `main`.

### Step B — Create Your ClickUp Workspace & Auto-Generate All 16 Tasks
1. In your browser (`app.clickup.com`), make sure you have a ClickUp Workspace created (free forever plan works) and invite your 3 teammates by email under **Settings -> People**.
2. Open `digital_baithak` in **Google Antigravity** (where you already connected ClickUp MCP) and paste this prompt:
   > *"Read `docs/owner/README_HASSAN_OWNER.md`. Using the connected ClickUp MCP tools, create a Space (or Folder/List) named `Digital Baithak` with statuses `TO DO`, `IN PROGRESS`, `IN REVIEW`, and `DONE`. Create all 16 tasks (`DB-01` through `DB-16`) from Section 2 below with their exact titles, due dates (Nov 28 to Dec 6, 2026), and assignees (Hassan Ali, Hamza Imran, M. Soban Hussain, Hamza Mudassir). Save a markdown table mapping every `DB-XX` tag to its created ClickUp Task ID and URL in `docs/owner/CLICKUP_MAP.md`, then commit and push `docs/owner/CLICKUP_MAP.md` to `main`."*

### Step C — Enable Branch Protection on GitHub (After `DB-14` CI Merges)
In `github.com/harryhassan/digital_baithak/settings/branches`:
* Add rule for `main` -> check **Require a pull request before merging** -> check **Require status checks to pass before merging**.

---

## 2. Master 16-Task ClickUp Backlog (Nov 28 – Dec 6, 2026)
| Tag | ClickUp Task Title | Assignee | GitHub | Due Date |
| :--- | :--- | :--- | :--- | :--- |
| `DB-01` | Repo Setup, ClickUp Board & DBP v1 Protocol Constants | Hassan Ali | `@harryhassan` | Nov 28 |
| `DB-02` | DBP v1 Binary Packet Encoder/Decoder (`!BBHII8s`) | Hassan Ali | `@harryhassan` | Nov 29 |
| `DB-03` | Reliable UDP ARQ Engine (ACKs, Retransmit, Deduplication) | Hassan Ali | `@harryhassan` | Nov 30 |
| `DB-04` | Serverless Peer Discovery (Broadcast + Bootstrap) & Heartbeat | Hassan Ali | `@harryhassan` | Dec 02 |
| `DB-05` | SE Artifacts: ADR-001, ADR-002, Sequence & Deployment Diagrams | Hassan Ali | `@harryhassan` | Dec 04 |
| `DB-06` | SE Artifacts: SRS, User Stories, Use Case & Activity Diagrams | Hamza Imran | `@HmzIrn` | Nov 29 |
| `DB-07` | Sender-FIFO Hold-Back Queue for Ordered Group Chat | Hamza Imran | `@HmzIrn` | Dec 01 |
| `DB-08` | Group Chat Manager + Bonus Private 1-to-1 Messaging | Hamza Imran | `@HmzIrn` | Dec 03 |
| `DB-09` | Interactive Terminal UI (`src/cli/app.py`) & CLI Polish | Hamza Imran | `@HmzIrn` | Dec 05 |
| `DB-10` | SE Artifacts: 4+1 Architecture View, Class & State Diagrams | M. Soban Hussain | `@M-Soban-Hussain` | Nov 30 |
| `DB-11` | 64KB File Chunker, Reassembler & SHA-256 Verifier | M. Soban Hussain | `@M-Soban-Hussain` | Dec 01 |
| `DB-12` | Distributed Manifest & Cross-Peer Replica Placement ($R >= 2$) | M. Soban Hussain | `@M-Soban-Hussain` | Dec 03 |
| `DB-13` | New-Peer Join Chunk Rebalancing & Storage Unit Tests | M. Soban Hussain | `@M-Soban-Hussain` | Dec 05 |
| `DB-14` | GitHub Actions CI Pipeline & Wire Protocol Specification Doc | Hamza Mudassir | `@hamzamudassir` | Nov 30 |
| `DB-15` | Multi-Source Parallel Chunk Downloader ($>= 2$ Peers) | Hamza Mudassir | `@hamzamudassir` | Dec 02 |
| `DB-16` | Mid-Download Fault Tolerance, Re-Replication & Benchmark Graphs | Hamza Mudassir | `@hamzamudassir` | Dec 05 |

---

## 3. Owner's Nightly 1-Prompt Auto-Merge (Run at 9:00 PM PKT Daily)
Paste this into Antigravity every night after your teammates finish their daily prompt:
> *"List all open Pull Requests in `harryhassan/digital_baithak` using `gh pr list`. For each PR, check `gh pr checks` and verify its changed files (`gh pr diff --name-only`) respect the ownership matrix in `README.md`. For every passing PR, squash-merge it into `main` via `gh pr merge --squash --delete-branch`, then update its corresponding `DB-XX` task in ClickUp (from `docs/owner/CLICKUP_MAP.md`) to status `DONE`."*