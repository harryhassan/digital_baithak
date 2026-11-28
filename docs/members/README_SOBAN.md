# Daily AI Agent Execution Guide — M. Soban Hussain (`@M-Soban-Hussain`)

**Role:** Lead 3 — Distributed Chunk Storage ($R \ge 2$), Manifest Sync & 4+1 Software Architecture  
**Allowed Paths:** `src/storage/`, `docs/se/ARCHITECTURE_4PLUS1.md`, `docs/se/ADR/ADR-004.md`, `docs/se/diagrams/class_diagram.mmd`, `docs/se/diagrams/state_peer_chunk.mmd`, `tests/test_distributed_storage.py`

---

## Daily Copy-Paste Prompt for Antigravity
> *"Read `AGENTS.md`, `README.md`, `docs/members/README_SOBAN.md`, and `docs/owner/CLICKUP_MAP.md`. Execute today's scheduled tasks strictly within my allowed file paths. Sync `main`, create the day's feature branch, write clean type-hinted Python 3.11+ code/diagrams/tests, run `pytest -v`, commit with `[DB-XX]`, push, open a Pull Request via `gh pr create`, and update my ClickUp task (`DB-XX`) with the PR link and status `IN REVIEW`."*

---

## Detailed Day-by-Day Plan (Nov 28 – Dec 6, 2026)

### Day 1 — Saturday, Nov 28, 2026 (`[DB-10]`)
* **Branch:** `feature/DB-10-architecture-4plus1`
* **Detailed Implementation:**
  1. Create `docs/se/ARCHITECTURE_4PLUS1.md` covering Kruchten's **4+1 Architectural View Model**:
     * **Logical View:** Protocol, Membership, Ordered Chat, Distributed Storage, and Parallel Transfer subsystems.
     * **Process / Concurrency View:** UDP listener thread, ARQ retransmission thread, heartbeat thread, and download worker pool.
     * **Development View:** Module dependency rules and package layout.
     * **Physical View:** Multi-peer P2P topology over UDP sockets.
     * **Scenarios (+1):** Peer join, ordered chat under packet loss, and source crash during multi-source download, plus C4 Context & Container Mermaid diagrams.
* **Commit:** `[DB-10] docs: create 4+1 architectural view model and C4 Mermaid diagrams`

### Day 2 — Sunday, Nov 29, 2026 (`[DB-10]`)
* **Branch:** `feature/DB-10-uml-class-and-state-diagrams`
* **Detailed Implementation:**
  1. Create `docs/se/diagrams/class_diagram.mmd` (Mermaid UML Class Diagram showing attributes, methods, composition, and dependencies across `Packet`, `ReliableUDPSocket`, `PeerTable`, `ChatManager`, `FileChunker`, `ManifestRegistry`, `ReplicaManager`, and `MultiSourceDownloader`).
  2. Create `docs/se/diagrams/state_peer_chunk.mmd` (Mermaid State Machine Diagram modeling Peer states `JOINING -> ACTIVE -> SUSPECT -> DEAD/LEFT` and File Download states `PENDING -> DOWNLOADING -> FAILOVER_RETRY -> VERIFIED`).
* **Commit:** `[DB-10] docs: add UML class and state machine Mermaid diagrams`

### Day 3 — Monday, Nov 30, 2026 (`[DB-11]`)
* **Branch:** `feature/DB-11-file-chunker-and-hasher`
* **Detailed Implementation:**
  1. Create `src/storage/chunker.py` (`FileChunker` & `ChunkData`):
     * `split_file(filepath: str, chunk_size: int = 65536) -> tuple[str, list[ChunkData]]`: splits files ($\ge 2\text{ MB}$) into `64 KB` chunks, computing per-chunk SHA-256 and whole-file SHA-256.
     * `reassemble_file(chunks: dict[int, bytes], total_chunks: int, expected_file_sha256: str, output_path: str) -> bool`: writes chunks in index order `0 .. total_chunks-1` and verifies whole-file SHA-256 integrity.
* **Commit:** `[DB-11] feat: implement 64KB file chunker, reassembler, and SHA-256 verifier`

### Day 4 — Tuesday, Dec 1, 2026 (`[DB-12]`)
* **Branch:** `feature/DB-12-distributed-manifest`
* **Detailed Implementation:**
  1. Create `src/storage/manifest.py` (`FileManifest` & thread-safe `ManifestRegistry`):
     * Tracks `file_id`, `filename`, `file_size`, `file_sha256`, `total_chunks`, `chunk_hashes: list[str]`, and `chunk_locations: dict[int, set[str]]` (mapping `chunk_index -> set of peer_ids`).
     * Methods `register_manifest`, `add_chunk_holder`, `remove_peer_from_all(peer_id)`, `get_under_replicated_chunks(min_replicas=2)`, and JSON serialization.
  2. Write `docs/se/ADR/ADR-004.md` justifying fixed `64 KB` chunk sizing and $R \ge 2$ striped placement (WP2 storage/bandwidth vs. fault-tolerance trade-off).
* **Commit:** `[DB-12] feat: implement distributed file manifest registry and ADR-004`

### Day 5 — Wednesday, Dec 2, 2026 (`[DB-12]`)
* **Branch:** `feature/DB-12-cross-peer-replica-placement`
* **Detailed Implementation:**
  1. Create `src/storage/replica_manager.py` (`ReplicaManager`):
     * Enforces **no single peer holds 100% of a file's chunks** by round-robin striping chunks across active peers.
     * Ensures **every chunk is stored on at least $R = 2$ distinct peers** using reliable `CHUNK_STORE` (`0x08`) transfers (base64-encoded chunk bytes + `file_id`, `chunk_index`, `chunk_sha256`).
     * Broadcasts `FILE_ANNOUNCE` (`0x07`) to the group once chunks are replicated.
* **Commit:** `[DB-12] feat: implement cross-peer chunk striping and R>=2 replica manager`

### Day 6 — Thursday, Dec 3, 2026 (`[DB-13]`)
* **Branch:** `feature/DB-13-new-peer-join-sync`
* **Detailed Implementation:**
  1. Add join-time synchronization in `src/storage/replica_manager.py`:
     * When a new peer joins, existing peers send their `ManifestRegistry` entries via `FILE_ANNOUNCE` (`0x07`).
     * Existing peers transfer a balanced subset of chunks (`CHUNK_STORE` `0x08`) to the newly joined peer so storage load is shared and updated in all manifests.
* **Commit:** `[DB-13] feat: implement file manifest sync and chunk rebalancing on peer join`

### Day 7 — Friday, Dec 4, 2026 (`[DB-13]`)
* **Branch:** `feature/DB-13-storage-unit-tests`
* **Detailed Implementation:**
  1. Create `tests/test_distributed_storage.py` testing:
     * A `2.5 MB` file splits into `40` chunks of `64 KB`.
     * Across a 4-peer cluster, every chunk has $\ge 2$ replicas and **no peer holds all 40 chunks**.
     * When a 5th peer joins, it receives the file list and takes over a share of chunks.
* **Commit:** `[DB-13] test: add unit tests for chunk striping, R>=2 replication, and join sync`

### Day 8 — Saturday, Dec 5, 2026 (`[DB-13]`)
* **Branch:** `feature/DB-13-auto-seed-files`
* **Detailed Implementation:**
  1. Add `seed_default_shared_files(peer_id, count=2, size_mb=2.2)` in `src/storage/replica_manager.py` so each peer automatically shares at least 2 files ($\ge 2\text{ MB}$ each) at startup as required by the CN project specification.
* **Commit:** `[DB-13] feat: add automatic 2MB+ peer sample file seeding on startup`

### Day 9 — Sunday, Dec 6, 2026 (`[DB-13]`)
* **Final Demo Prep:** Verify `/files` displays all 8 shared files (2 per peer $\times$ 4 peers) with $R \ge 2$ replica distributions across peers.