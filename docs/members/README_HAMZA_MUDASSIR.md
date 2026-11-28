# Daily AI Agent Execution Guide — Hamza Mudassir (`@hamzamudassir`)

**Role:** Lead 4 — Parallel Multi-Source Download, Mid-Download Fault Tolerance, CI & CN Benchmarks  
**Allowed Paths:** `src/transfer/`, `scripts/`, `.github/workflows/ci.yml`, `docs/cn_report/`, `tests/test_fault_tolerant_download.py`

---

## Daily Copy-Paste Prompt for Antigravity
> *"Read `AGENTS.md`, `README.md`, `docs/members/README_HAMZA_MUDASSIR.md`, and `docs/owner/CLICKUP_MAP.md`. Execute today's scheduled tasks strictly within my allowed file paths. Sync `main`, create the day's feature branch, write clean type-hinted Python 3.11+ code/CI/benchmarks/tests, run `pytest -v`, commit with `[DB-XX]`, push, open a Pull Request via `gh pr create`, and update my ClickUp task (`DB-XX`) with the PR link and status `IN REVIEW`."*

---

## Detailed Day-by-Day Plan (Nov 28 – Dec 6, 2026)

### Day 1 — Saturday, Nov 28, 2026 (`[DB-14]`)
* **Branch:** `feature/DB-14-github-actions-ci`
* **Detailed Implementation:**
  1. Create `.github/workflows/ci.yml` triggered on `push` and `pull_request` to `main`:
     * Uses `actions/checkout@v4` and `actions/setup-python@v5` (`python-version: "3.11"`).
     * Installs `pytest` and runs `pytest -v`.
* **Commit:** `[DB-14] ci: add GitHub Actions workflow for automated pytest verification`

### Day 2 — Sunday, Nov 29, 2026 (`[DB-14]`)
* **Branch:** `feature/DB-14-protocol-specification-doc`
* **Detailed Implementation:**
  1. Create `docs/cn_report/PROTOCOL_SPEC.md` containing the formal application-layer wire specification (`DBP v1`) required by the CN specification:
     * ASCII 32-bit-wide packet header layout diagram (`!BBHII8s`), byte order (Network Big-Endian), field sizes, and `MsgType` table (`0x01`–`0x0B`).
     * JSON/binary payload schemas and message exchange state diagrams for Join, Group Chat, File Announce, Chunk Store, and Multi-Source Chunk Fetch so any external peer implementation can interoperate.
* **Commit:** `[DB-14] docs: write formal DBP v1 wire-level protocol specification`

### Day 3 — Monday, Nov 30, 2026 (`[DB-15]`)
* **Branch:** `feature/DB-15-parallel-multisource-downloader`
* **Detailed Implementation:**
  1. Create `src/transfer/downloader.py` (`MultiSourceDownloader`):
     * Queries `ManifestRegistry` for all replica peers holding each `chunk_index` of `file_id`.
     * Uses `concurrent.futures.ThreadPoolExecutor(max_workers=4)` to request distinct chunks **in parallel from $\ge 2$ source peers simultaneously** via `CHUNK_REQUEST` (`0x09`).
     * Matches incoming `CHUNK_DATA` (`0x0A`) responses, verifies each chunk's SHA-256 digest against `manifest.chunk_hashes[chunk_index]`, reassembles the file via `FileChunker.reassemble_file()`, and verifies whole-file SHA-256.
* **Commit:** `[DB-15] feat: implement parallel multi-source chunk downloader across >=2 peers`

### Day 4 — Tuesday, Dec 1, 2026 (`[DB-16]`)
* **Branch:** `feature/DB-16-mid-download-fault-tolerance`
* **Detailed Implementation:**
  1. Create `src/transfer/fault_handler.py` (`DownloadFaultHandler`):
     * Subscribes to `HeartbeatMonitor`'s `on_peer_left(dead_peer_id)` event AND enforces a `1.5s` per-chunk request timeout.
     * When a source peer crashes or leaves mid-download, immediately blacklists `dead_peer_id` for that download, re-queues any incomplete chunks assigned to that peer onto surviving replica peers in `ManifestRegistry`, and finishes the download seamlessly.
* **Commit:** `[DB-16] feat: add mid-download replica failover on source peer crash`

### Day 5 — Wednesday, Dec 2, 2026 (`[DB-16]`)
* **Branch:** `feature/DB-16-bonus-rereplication`
* **Detailed Implementation:**
  1. Add bonus **automatic chunk re-replication** in `src/transfer/fault_handler.py`:
     * Whenever a peer crashes or leaves, scans `ManifestRegistry.get_under_replicated_chunks(min_replicas=2)`.
     * If this node holds a surviving replica of an under-replicated chunk, pushes a fresh `CHUNK_STORE` (`0x08`) copy to another active peer and updates the manifest so $R \ge 2$ is restored across the swarm.
* **Commit:** `[DB-16] feat: implement automatic chunk re-replication when peer leaves`

### Day 6 — Thursday, Dec 3, 2026 (`[DB-16]`)
* **Branch:** `feature/DB-16-fault-tolerance-tests`
* **Detailed Implementation:**
  1. Create `tests/test_fault_tolerant_download.py` launching 4 localhost peers, distributing a `2.5 MB` file across Peers 1–3, starting a parallel download on Peer 4, forcibly terminating Peer 2 mid-transfer, and asserting Peer 4 completes the download with an identical SHA-256 hash and records failover to Peer 3.
* **Commit:** `[DB-16] test: verify mid-download failover and SHA-256 integrity under peer crash`

### Day 7 — Friday, Dec 4, 2026 (`[DB-16]`)
* **Branch:** `feature/DB-16-demo-and-benchmark-scripts`
* **Detailed Implementation:**
  1. Create `scripts/demo_4_peers.py` (automated 4-peer live demo script spawning Peers 1–4 on localhost ports `9001–9004`, exchanging ordered group chat, sharing 2 MB+ files, starting a multi-source download, killing Peer 2 mid-download, and printing SHA-256 verification).
  2. Create `scripts/benchmark_runner.py` measuring and plotting PNG graphs into `docs/cn_report/graphs/`:
     * Graph 1: Group Chat Delivery Latency & Delivery Ratio under `0%`, `5%`, `10%`, and `20%` simulated UDP packet loss.
     * Graph 2: File Download Throughput (`MB/s`) comparing 1-source vs. 2-source vs. 3-source parallel downloads.
     * Graph 3: Mid-Download Peer Crash Failover Recovery Time.
* **Commit:** `[DB-16] feat: add 4-peer demo orchestrator and CN benchmark graph generator`

### Day 8 — Saturday, Dec 5, 2026 (`[DB-16]`)
* **Branch:** `feature/DB-16-benchmark-report`
* **Detailed Implementation:**
  1. Execute `python scripts/benchmark_runner.py` to generate the PNG graphs in `docs/cn_report/graphs/`.
  2. Write `docs/cn_report/BENCHMARKS.md` analyzing the experimental measurements, throughput gains, and reliability trade-offs (WP2).
* **Commit:** `[DB-16] docs: add measured CN performance results and benchmark analysis`

### Day 9 — Sunday, Dec 6, 2026 (`[DB-16]`)
* **Final Demo Prep:** Run `python scripts/demo_4_peers.py` with the full team to verify live evaluation readiness.