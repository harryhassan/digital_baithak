# AGENTS.md — Mandatory Rules for All AI Coding Agents

This file is read automatically by **Google Antigravity, Claude Code, OpenAI Codex, and GitHub Copilot**. Obey every rule below on every task:

1. **Always Sync `main` First:** Before starting any daily task, run `git checkout main && git pull origin main` and create the day's `feature/DB-XX-<slug>` branch. Never push directly to `main` unless explicitly acting as Repo Owner (`@harryhassan`) updating `docs/owner/CLICKUP_MAP.md`.
2. **Strict Path Isolation:** Only create or modify files inside the assigned directories listed in `README.md` Section 2 for the active teammate. Never touch another member's files.
3. **Wire Protocol Compliance:** Every network packet across all modules MUST use the exact 20-byte big-endian header `!BBHII8s` (`MAGIC_BYTE = 0xDB`, `PROTOCOL_VERSION = 0x01`) and `MsgType` enum defined in `src/protocol/constants.py`.
4. **Local Verification Before Commit:** Run `pytest -v` before committing. Fix any failing tests or import errors before pushing.
5. **Commit & PR Naming:**
   * Commit message format: `[DB-XX] <type>: <concise summary>`
   * Push branch: `git push -u origin feature/DB-XX-<slug>`
   * Open Pull Request via GitHub CLI: `gh pr create --base main --title "[DB-XX] <title>" --body "Automated PR for DB-XX. Tests passing."`
6. **ClickUp MCP Sync (End of Every Task):**
   * Look up the task's ClickUp ID in `docs/owner/CLICKUP_MAP.md` (or search ClickUp for `DB-XX`).
   * Post a comment on the ClickUp task containing the GitHub Pull Request URL.
   * Update the ClickUp task status to `IN REVIEW`.