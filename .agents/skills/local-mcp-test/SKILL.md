---
name: local-mcp-test
description: >-
  Use this skill when testing uncommitted changes in agent-tracker-mcp locally
  before pushing to GitHub, switching ~/.gemini/config/mcp_config.json between
  local .venv and the GitHub uv entry, or clearing stale uv cache after a push.
---

# Local MCP Test & Release Switch Workflow

Follow this procedure when iterating locally on `agent-tracker-mcp` and restoring the production GitHub configuration afterward.

## Phase 1: Switch to Local Mode
1. Read `~/.gemini/config/mcp_config.json` and save/note the `"agent-tracker"` entry (normally `uv run --with agent-tracker-mcp @ git+https://github.com/minhtan2510/agent-tracker-mcp agent-tracker-mcp`).
2. Update `"agent-tracker"` in `~/.gemini/config/mcp_config.json` to run the local venv binary directly:
   ```json
   "agent-tracker": {
     "command": "<repo-root>/.venv/bin/agent-tracker-mcp"
   }
   ```
3. Validate JSON syntax:
   `python3 -c "import json; json.load(open('/home/minhtan/.gemini/config/mcp_config.json'))"`
4. Remind the user to reload MCP servers in the IDE if Python files changed (`dashboard.html` reloads on browser `F5` with `Cache-Control: no-store`).

## Phase 2: Verify Changes Locally
1. Run the unit test suite:
   `uv run python -m unittest discover -s tests -v`
2. If `src/agent_tracker_mcp/static/dashboard.html` changed, extract its `<script>` block and verify syntax with `node --check`.
3. Optionally check the live dashboard HTTP response on `http://127.0.0.1:8765/`.

## Alternative: Zero-Config Preview Server on Port 8766
Use this when `~/.gemini/config/mcp_config.json` stays on GitHub `uv` and you want to preview uncommitted `dashboard.html` or `server.py` changes without restarting the IDE Hub on `8765`:
1. Start a temporary daemon running `TrackerRuntime(host="127.0.0.1", port=8766)` with `AGENT_TRACKER_SKIP_UPDATE_CHECK=1` via `uv run python` (store the script in the conversation scratch directory, not inside the repo).
2. Confirm port `8766` serves the new code marker (e.g., `curl -fsS http://127.0.0.1:8766/ | grep -c "<marker>"`).
3. Drive simulated workflows live against `http://127.0.0.1:8766/api/rpc` using JSON `{"action": "<tool>", "params": {...}}` (supports `init_workflow`, `update_step`, `set_agent_status`, `finish_workflow` with short keys `wf`/`i`/`s`/`d`/`f`/`a`/`ag`/`pa`).
4. When done, stop the daemon task, remove the scratch script, and confirm port `8766` is closed (`ss -tlnp | grep 8766`).

## Phase 3: Finalize & Restore GitHub Mode (Only When User Requests)
1. Never commit or push without explicit user instruction. Once requested, commit and push `main` to `origin`.
2. Restore `~/.gemini/config/mcp_config.json` `"agent-tracker"` back to GitHub using:
   `uv run agent-tracker-install --yes --force --no-rules`
   (or manually set `command: "uv"`, `args: ["run", "--with", "agent-tracker-mcp @ git+https://github.com/minhtan2510/agent-tracker-mcp", "agent-tracker-mcp"]`).
3. Purge cached Git builds so `uv` pulls the latest commit:
   `uv cache clean --force agent-tracker-mcp`
4. Ensure no stale Hub process holds port `8765` (`ss -tlnp | grep 8765` on Linux, `lsof -i :8765` on macOS) before reloading MCP—otherwise the newly downloaded process falls back to Client mode.
5. Verify the running Hub version via `http://127.0.0.1:8765/api/update-status` (append `?refresh=1` if still inside the 10-minute TTL window after a push; check `local_sha`, `remote_sha`, `checked_at`, and `error`).
