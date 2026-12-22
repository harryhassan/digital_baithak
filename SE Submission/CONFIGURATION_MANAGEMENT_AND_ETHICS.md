# Software Configuration Management, SDLC, AI-Augmented SE & Ethics

**Course:** EC-360 Software Engineering (Weeks 1, 2 & 4)  
**Repository:** https://github.com/harryhassan/digital_baithak (`main` @ `e29df53`)  
**Updated:** 2026-12-20

---

## 1. Software Engineering Foundations (Week 1)

### 1.1 The Three Pillars of Engineered Software (`Software = Instructions + Data Structures + Documentation`)
- **Instructions:** 16 modular Python source modules (`src/`) + 11 C11 modules (`digital_baithak_c/src/`), packaged as standalone Windows EXEs.
- **Data Structures:** DBP v1 20-byte header, C11 8-byte header, 100-byte binary chunk envelope, `PeerTable`, `SenderFIFOQueue`, `ManifestRegistry`, immutable SHA-256 manifests.
- **Documentation:** IEEE 830 SRS PDF, SRS v2.0, 4+1 SAD v2.0, 6 ADRs, 17 Mermaid diagrams (`.mmd` + `.png`), protocol specs, benchmark report, Sprint Plan, and user guides.

### 1.2 The Iceberg Principle (TCO & Maintenance)
Writing initial syntax is only a fraction of lifetime engineering effort; **70%+** lies in verification, integration, bug fixing, adaptation, and documentation. Digital Baithak directly invests in automated tests (64 `pytest` + 6 CTest), modular interfaces, and living Diagrams-as-Code to control maintenance cost.

### 1.3 The 4 Pillars of AI-Augmented SE (2023–2026 Era, Week 1 Slides 25–32)

| Pillar | Definition | How Applied in Digital Baithak |
| :--- | :--- | :--- |
| **Prompt Engineering** | Precise instructions guiding LLMs | Structured daily Sprint 1 task specs (`DB-01`–`DB-16`) referencing exact module contracts and DBP v1 byte formats. |
| **Context Engineering** | Feeding repository rules & state | Maintained `PROJECT_CONTEXT_AND_HANDOFF.md` & `CHANGELOG.md` so AI sessions stayed grounded on commit history, paths, and wire rules. |
| **Harness Engineering** | Automated guardrails verifying AI output | GitHub Actions `pytest` CI (64 checks), CTest (6 checks), `git diff --check`, strict directory ownership audits before every PR merge. |
| **Loop Engineering** | Iterative plan-build-verify-fix cycles | Human-in-the-loop planning, test execution, visual EXE inspection (catching `[WinError 5]` & `QTextBrowser.appendHtml()`), and rollback discipline (reverting unverified MinGW C binary). |

### 1.4 Legal Compliance & Professional Ethics (CLO-2, Week 1 Slides 35–37)
- **Competence & AI Verification:** Every AI-assisted change was verified with real unit/integration tests and visual checks — never blindly trusted. (Example: unverified MinGW build was rolled back when peer discovery failed.)
- **Confidentiality & Security:** No credentials, API keys, or personal data were committed to Git. `.vscode/` and local handoff docs remain excluded.
- **Transparency & Honesty:** Reports explicitly distinguish real loopback UDP measurements from controlled-delay modeled charts (`BENCHMARKS.md`), disclose the two-peer 1-copy exception, disclose unencrypted LAN scope, and flag that the tracked C EXE predates Dec 15 fixes (`d33e677`, `678563e`).
- **IP & Licensing:** Repository includes an explicit open-source `LICENSE`; dependencies use permissive standard/open licenses (Python stdlib, PySide6/LGPL, pytest/MIT, ReportLab/BSD).

---

## 2. SDLC Model Selection & Maintenance Categories (Week 2)

### 2.1 Why Agile Scrum + Prototyping (Not Classical Waterfall)
Classical Waterfall assumes stable, fully known requirements and zero rework between phases. Digital Baithak's dual-course scope evolved rapidly (adding `PRIVATE_MSG`, C11 `DB-17`, PySide6 GUI, 1,200 B fragmentation, and `TRANSFER_STATUS`). **Agile Scrum** with a **Sprint 0 Architectural Runway** enabled working increments every day, continuous CI feedback, and low-cost course correction.

### 2.2 Traditional vs. AI-Enabled SDLC in Digital Baithak

| SDLC Phase | Traditional Practice | AI-Enabled Practice Used |
| :--- | :--- | :--- |
| **Feasibility** | Manual UDP/TCP study | Rapid protocol sizing, fragmentation math & risk identification |
| **Requirements** | Hand-written static SRS | Structured FR/NFR drafting, IEEE 830 PDF & RTM traceability |
| **Design** | Manual UML drawing | Diagrams-as-Code (Mermaid `.mmd` -> PNG), ADR trade-off tables |
| **Coding & Unit Tests** | Manual module writing | Co-pilot scaffolding verified by 64 pytest + 6 CTest assertions |
| **Integration & QA** | Manual 4-terminal checks | Automated 4-peer crash failover tests + CI + visual EXE checks |
| **Maintenance** | Reactive ad-hoc patching | Root-cause analysis across Git history & targeted regression tests |

### 2.3 The 4 Categories of Software Maintenance (Real Project Examples)

| Maintenance Type | Real Digital Baithak Commit / PR Example |
| :--- | :--- |
| **Corrective** (Fix defects) | `transport.c` missing `<stdlib.h>` causing MSVC `malloc()` pointer truncation (`678563e`); `QTextBrowser.appendHtml()` fix (`9b3134c`); C share-retry rollback (`d33e677`); packaged EXE `[WinError 5]` fix (`4d9e257`). |
| **Adaptive** (New environment) | MSVC `small` keyword rename (`small_font`), 4 MiB `test_network` stack, VS 2026 CMake generator (`678563e`); Windows Firewall subnet rule (`firewall.c`). |
| **Perfective** (Enhance UX/perf) | 1,200 B LAN-safe fragment cap (`9b3134c`); `TRANSFER_STATUS (0x0C)` GUI progress bar & background chat ACK warnings (PR #37); PySide6 desktop GUI & standalone EXE (PR #38). |
| **Preventive** (Reduce future risk) | Socket/thread hardening (PR #29); live membership checks during rebalance & session reset (`678563e`); 64 automated regression tests & CI branch protection. |

---

## 3. Software Configuration Management (SCM — Week 4)

### 3.1 Codelines, Baselines & Mainline
- **Mainline:** Protected `main` branch on GitHub (`harryhassan/digital_baithak`). Direct commits blocked for normal flow; requires PR + green `pytest` CI check.
- **Controlled Baselines:**
  - **Baseline v1.0 (`9edbc6b`, Dec 3):** Sprint 1 complete (`DB-01`–`DB-16`, Python DBP v1 CLI, 51/51 `pytest`, `BENCHMARKS.md`).
  - **Baseline v1.5 (`62d8809`, Dec 13):** Dual-edition integration (`origin/Hamza` peer-ID fix + `origin/formatted` C11 Win32 GUI `DB-17`).
  - **Baseline v2.0 (`e29df53`, Dec 15):** PySide6 GUI, `TRANSFER_STATUS (0x0C)`, C lifecycle fixes, tracked Python & C EXEs (64/64 `pytest`, 6/6 CTest).

### 3.2 Version Control, Branching & Issue Traceability
- **Branch Naming:** `feature/DB-XX-<slug>` for planned tasks; `fix/<scope>` for targeted defects (e.g., `fix/c-peer-lifecycle`, `fix/python-chat-transfer-progress`).
- **Commit Convention:** `[DB-XX] <type>: <concise summary>` (e.g., `[DB-03] feat: build reliable UDP layer...`), merged via **squash merge** with branch deletion.
- **GitHub <-> ClickUp Traceability:** Every Sprint 1 PR (`#1`–`#33`) links directly to its ClickUp task ID (`DB-01`–`DB-16` in `project_management/CLICKUP_MAP.md`).
- **Reproducible Builds & Ignored Artifacts:** `.gitignore` excludes `build/`, `dist/`, `__pycache__/`, `.pytest_cache/`, and local `share/`; build specs (`CMakeLists.txt`, `scripts/build_python_gui.ps1`, `DigitalBaithakPython.spec`, `requirements-*.txt`) are version-controlled.
