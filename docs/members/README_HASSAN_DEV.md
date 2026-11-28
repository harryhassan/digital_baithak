# Daily AI Agent Execution Guide — Hassan Ali (`@harryhassan`)

**Role:** Lead 1 — Binary Wire Protocol, Reliable UDP ARQ, Peer Discovery & Architecture ADRs  
**Allowed Paths:** `src/protocol/`, `src/membership/`, `docs/se/ADR/ADR-001.md`, `docs/se/ADR/ADR-002.md`, `docs/se/diagrams/sequence_join_chat.mmd`, `docs/se/diagrams/deployment.mmd`, `tests/test_protocol_and_discovery.py`

---

## Daily Copy-Paste Prompt for Antigravity
> *"Read `AGENTS.md`, `README.md`, `docs/members/README_HASSAN_DEV.md`, and `docs/owner/CLICKUP_MAP.md`. Execute today's scheduled tasks strictly within my allowed file paths. Sync `main`, create the day's feature branch, write clean type-hinted Python 3.11+ code/diagrams/tests, run `pytest -v`, commit with `[DB-XX]`, push, open a Pull Request via `gh pr create`, and update my ClickUp task (`DB-XX`) with the PR link and status `IN REVIEW`."*

---

## Detailed Day-by-Day Plan (Nov 28 – Dec 6, 2026)

### Day 1 — Saturday, Nov 28, 2026 (`[DB-01]`)
* **Branch:** `feature/DB-01-protocol-constants`
* **Detailed Implementation:**
  1. Create `src/protocol/constants.py` containing:
     * `MAGIC_BYTE: int = 0xDB`
     * `PROTOCOL_VERSION: int = 0x01`
     * `HEADER_FORMAT: str = "!BBHII8s"`
     * `HEADER_SIZE: int = 20`
     * `MAX_UDP_PAYLOAD: int = 60000`
     * `CHUNK_SIZE: int = 65536` (`64 KB`)
     * `REPLICATION_FACTOR: int = 2`
     * `HEARTBEAT_INTERVAL: float = 2.0`
     * `PEER_TIMEOUT: float = 6.0`
     * `ACK_TIMEOUT: float = 0.25`
     * `MAX_RETRIES: int = 8`
     * `MsgType(IntEnum)`: `JOIN=0x01`, `PEER_LIST=0x02`, `HEARTBEAT=0x03`, `LEAVE=0x04`, `CHAT_MSG=0x05`, `ACK=0x06`, `FILE_ANNOUNCE=0x07`, `CHUNK_STORE=0x08`, `CHUNK_REQUEST=0x09`, `CHUNK_DATA=0x0A`, `PRIVATE_MSG=0x0B`.
* **Commit:** `[DB-01] feat: add DBP v1 protocol constants and message type definitions`

### Day 2 — Sunday, Nov 29, 2026 (`[DB-02]`)
* **Branch:** `feature/DB-02-binary-packet-codec`
* **Detailed Implementation:**
  1. Create `src/protocol/packet.py` with:
     * `@dataclass class Packet`: `msg_type: MsgType`, `seq_num: int`, `sender_id: str`, `payload: bytes`, `version: int = PROTOCOL_VERSION`.
     * `pack(self) -> bytes`: encodes 8-byte ASCII `sender_id` (padded/truncated safely) + `!BBHII8s` header + raw `payload`.
     * `@classmethod def unpack(cls, data: bytes) -> "Packet"`: validates `len(data) >= 20`, `magic == 0xDB`, `version == 0x01`, and `len(data) - 20 == payload_len`; raises `ValueError` on malformed packets.
     * Helper methods `from_json(msg_type, seq_num, sender_id, obj)` and `json_payload() -> dict`.
  2. Create `tests/test_protocol_and_discovery.py` testing round-trip binary packing, JSON payload encoding, invalid magic bytes, and truncated headers.
* **Commit:** `[DB-02] feat: implement 20-byte big-endian DBP packet encoder and decoder`

### Day 3 — Monday, Nov 30, 2026 (`[DB-03]`)
* **Branch:** `feature/DB-03-reliable-udp-arq`
* **Detailed Implementation:**
  1. Create `src/protocol/reliable_udp.py` (`ReliableUDPSocket`):
     * Binds `socket.socket(AF_INET, SOCK_DGRAM)` with `SO_REUSEADDR` and `SO_BROADCAST`.
     * Runs a daemon `recvfrom` loop thread and a daemon retransmission monitor thread.
     * `send_reliable(packet, addr)`: assigns monotonic `seq_num`, stores `(packet_bytes, addr, sent_time, retries)` in `unacked_buffer`, and retransmits every `ACK_TIMEOUT` (`0.25s`) up to `MAX_RETRIES` (`8`) until an `ACK` (`0x06`) with matching `seq_num` is received.
     * Deduplication: maintains `seen_packets: OrderedDict[tuple[str, int], float]` so duplicate packets still trigger an `ACK` reply to the sender but are NOT delivered twice to application handlers.
     * Supports `simulated_loss_rate: float = 0.0` for CN packet-loss benchmark experiments.
* **Commit:** `[DB-03] feat: build reliable UDP layer with ACK retransmission and deduplication`

### Day 4 — Tuesday, Dec 1, 2026 (`[DB-04]`)
* **Branch:** `feature/DB-04-peer-discovery`
* **Detailed Implementation:**
  1. Create `src/membership/peer_table.py` (`PeerInfo` dataclass + thread-safe `PeerTable` with `upsert_peer`, `remove_peer`, `get_active_peers`, `to_dict_list`).
  2. Create `src/membership/discovery.py` (`PeerDiscovery`):
     * Broadcasts `JOIN` (`0x01`) over LAN `255.255.255.255` across configured peer port range (`9001–9010`) AND optionally sends `JOIN` to a `--bootstrap ip:port` peer.
     * Existing peers respond with `PEER_LIST` (`0x02`) containing all known active peers so the bootstrap node is never needed afterward.
* **Commit:** `[DB-04] feat: implement serverless UDP broadcast and bootstrap peer discovery`

### Day 5 — Wednesday, Dec 2, 2026 (`[DB-04]`)
* **Branch:** `feature/DB-04-heartbeat-monitor`
* **Detailed Implementation:**
  1. Create `src/membership/heartbeat.py` (`HeartbeatMonitor`):
     * Sends `HEARTBEAT` (`0x03`) every `2.0s` to all active peers.
     * Handles graceful `LEAVE` (`0x04`) immediately.
     * Sweeps `PeerTable` every `1.0s`; if `now - peer.last_seen > PEER_TIMEOUT` (`6.0s`), marks peer dead and fires `on_peer_left(peer_id)` callbacks (used by `DownloadFaultHandler` and `ReplicaManager`).
  2. Expand `tests/test_protocol_and_discovery.py` with a 4-peer localhost test verifying discovery, heartbeats, and crash detection.
* **Commit:** `[DB-04] feat: add heartbeat liveness monitor and crash detection callbacks`

### Day 6 — Thursday, Dec 3, 2026 (`[DB-05]`)
* **Branch:** `feature/DB-05-adrs-and-sequence-diagrams`
* **Detailed Implementation:**
  1. Write `docs/se/ADR/ADR-001.md` (Custom Reliable UDP over TCP/Central Server — analyzing WP2 speed vs. reliability trade-offs).
  2. Write `docs/se/ADR/ADR-002.md` (Serverless LAN Broadcast + Bootstrap Hybrid Membership).
  3. Create `docs/se/diagrams/sequence_join_chat.mmd` with Mermaid sequence diagrams for Peer Join + `PEER_LIST` sync and Reliable Group Chat + `ACK`.
* **Commit:** `[DB-05] docs: add ADR-001, ADR-002, and Mermaid sequence diagrams`

### Day 7 — Friday, Dec 4, 2026 (`[DB-05]`)
* **Branch:** `feature/DB-05-deployment-diagram`
* **Detailed Implementation:**
  1. Create `docs/se/diagrams/deployment.mmd` (Mermaid Deployment Diagram illustrating 4 decentralized peer nodes communicating over UDP sockets with local chunk stores).
  2. Update `README.md` with exact CLI run instructions and quickstart commands.
* **Commit:** `[DB-05] docs: add deployment diagram and quickstart commands`

### Day 8 — Saturday, Dec 5, 2026 (`[DB-01]`)
* **Branch:** `feature/DB-01-integration-polish`
* **Detailed Implementation:**
  1. Run end-to-end 4-peer localhost tests across all merged modules and fix any port-binding or thread-shutdown edge cases.
* **Commit:** `[DB-01] fix: harden socket cleanup and cross-module integration`

### Day 9 — Sunday, Dec 6, 2026 (`[DB-01]`)
* **Final Submission & Live Demo:** Generate final LMS ZIP archive (protocol spec + design + diagrams + graphs + code) and run live 4-peer termination demo.