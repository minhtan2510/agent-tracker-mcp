# agent-tracker-mcp

Real-time Node Graph and workflow progress dashboard MCP server for coding agents. It streams live workflow steps, subagent hierarchies, and granular activities (`read`, `edit`, `write`, `search`, `research`, `delete`) to a local web dashboard with zero external dependencies beyond the `mcp` SDK.

## Features

- **Bilateral Mirror Node Graph**: Visualizes `Subagent` trees (`.wing-left`) ← centered `Main Agent` hub → direct `Step` cards (`.wing-right`) with collapsible per-step `Activity` cards (`READ`, `EDIT`, `WRITE`, `SEARCH`, `RESEARCH`, `DELETE`) and animated SVG Bezier edges.
- **Conversation Accordion Sidebar**: Groups related workflows by `conversation_id` (or automatically per runtime session) into collapsible sidebar sections.
- **Granular File & Research Activity**: Tracks which agent is reading, editing, writing, searching, researching, or deleting files in real time via `update_step` and `report_file_activity`, with automatic step association and deduplication.
- **Token- & Performance-Optimized**: Compact tool schemas/responses, auto-completion of prior running/pending steps when advancing, compact state slicing, and zero-deepcopy SSE delta broadcasting (skipped automatically when no browser tabs are connected).
- **Multi-Session Hub/Client Runtime**: The first MCP process binds the HTTP/SSE server as the **Hub**; additional concurrent agent sessions automatically run in **Client** mode and forward RPCs to the same dashboard.
- **Zero-Config Installer**: `agent-tracker-install` detects Antigravity, Cursor, and Claude Desktop configs, creates a `.bak` backup before merging, and installs a global `agent-tracker-dashboard` command.

## Prerequisites

- Python `>= 3.10`
- [`uv`](https://docs.astral.sh/uv/) (recommended for `uvx` / `uv run` installation)

## Quick Start

### 1. Auto-install into your MCP client

Run the installer directly from GitHub with `uvx` to detect Antigravity, Cursor, or Claude Desktop configurations, append the `agent-tracker` entry, and install `agent-tracker-dashboard` into `~/.local/bin`:

```bash
uvx --from git+https://github.com/minhtan2510/agent-tracker-mcp agent-tracker-install
```

> [!TIP]
> Pass `--yes` (`-y`) for non-interactive mode, `--dry-run` to preview changes without writing files, `--local` to configure your local `.venv` entrypoint, `--repo-url <url>` for custom forks, `--config <path>` to target a specific JSON config file, `--bin-dir <dir>` / `--no-launcher` to customize or skip the `agent-tracker-dashboard` launcher, or `--rules-path <path>` / `--no-rules` to customize or skip appending Agent Tracker rules to `~/.gemini/GEMINI.md` (with a preserved `.bak` backup).

<details>
<summary>Agent Rules (for Cursor / Claude / manual setup)</summary>

When installing for **Antigravity**, `agent-tracker-install` automatically appends these rules to `~/.gemini/GEMINI.md`. For **Cursor** (`.cursorrules`), **Claude** (`CLAUDE.md`), or manual setups, copy and paste:

```markdown
<!-- AGENT_TRACKER_START -->
## Agent Tracker (MCP)

When the `agent-tracker` MCP server is available, you MUST call `init_workflow(t, st, ag?)` as your **very first tool call** before reading/editing files, running commands, or invoking subagents on ANY task that uses tools (coding, debugging, refactoring, research, shell commands). Only skip tracking when answering purely from text with zero tool calls.

### Workflow
1. **Start**: Call `init_workflow(t, st, ag?)` before the first action (`t`=task title, `st`=list of step titles, `ag`=default agent, default `"Main Agent"`), then immediately call `update_step(i=1, s="running", ...)` for step 1.
2. **Track steps**: Call `update_step(i, s, d?, ag?, f?, a?, pa?, wf?)` with 1-based step index `i` and status `s` (`pending|running|done|error|skipped`). Setting a step to `"running"` auto-completes prior `"running"` and `"pending"` steps for the same agent (`ag`) only — mark unused earlier steps `"skipped"` before advancing if needed.
3. **File/research ops (Balanced)**: Pass the step's primary file/query via `f` and action `a` (`read|edit|write|search|research|delete`) directly in `update_step`. Call `report_file_activity(ag, a, f, d?, pa?, i?, wf?)` only for additional notable files/ops in the same step (do not spam trivial reads).
4. **Subagents & Swarm**: For delegated work (`invoke_subagent` / `/swarm`), register/update each worker immediately with `set_agent_status(ag="<Role>", s="running"|"done"|"error", pa="Main Agent", d?, wf?)` (no extra step required), or use `add_step(t, ag?, after?, pa?, wf?)` + `update_step(...)` / `report_file_activity(...)`. Include `wf="<wf_id>"` and `pa="<Parent>"` in worker prompts so isolated workers update the coordinator's workflow directly. Use `log_event(m, lv?, ag?, wf?)` (`info|success|warn|error`) only for key warnings/errors.
5. **Finish**: Always call `finish_workflow(s="done"|"error", d?, wf?)` before your final reply.

### Rules
- Use the exact short parameter names above (`t`, `st`, `i`, `s`, `d`, `ag`, `f`, `a`, `pa`, `m`, `lv`, `after`, `wf`) when calling `agent-tracker` tools.
- Never let a tracker failure block the user's task; if a tracker call fails, briefly note the exact error in one line and continue the task (do not silently disable tracking for later turns).
<!-- AGENT_TRACKER_END -->
```

</details>

<details>
<summary>Manual MCP configuration & local editable install</summary>

Add `agent-tracker` to your MCP client configuration (for example `mcp_config.json`):

```json
{
  "mcpServers": {
    "agent-tracker": {
      "command": "uv",
      "args": [
        "run",
        "--with",
        "agent-tracker-mcp @ git+https://github.com/minhtan2510/agent-tracker-mcp",
        "agent-tracker-mcp"
      ]
    }
  }
}
```

For local development:

```bash
git clone https://github.com/minhtan2510/agent-tracker-mcp.git
cd agent-tracker-mcp
uv sync
```

You can then register the local `.venv` binary directly:

```bash
uv run agent-tracker-install --local
```

</details>

### 2. Open the dashboard

Once an agent initializes a workflow, open the dashboard in your browser:

- **URL**: `http://agent-tracker.localhost:8765` (fallback: `http://127.0.0.1:8765`)
- **CLI (from any directory)**:

```bash
agent-tracker-dashboard
```

> [!NOTE]
> Make sure `~/.local/bin` is in your `PATH` to invoke `agent-tracker-dashboard` from anywhere, or run `uv run agent-tracker-dashboard` from the repository directory.

## Update & Uninstall

### Update

1. **GitHub `uv` mode (default)** — clear the cached package and reload/restart your MCP client so it pulls the latest commit:

```bash
uv cache clean --force agent-tracker-mcp
```

2. **Refresh Agent Tracker rules & launcher** — re-run the installer with `--force` to update `~/.gemini/GEMINI.md` and the `agent-tracker-dashboard` launcher (a `.bak` backup is preserved; pass `--no-rules` or `--no-launcher` to skip either part):

```bash
uvx --from git+https://github.com/minhtan2510/agent-tracker-mcp agent-tracker-install --force
```

3. **Local dev install** — pull the latest changes and re-sync your virtual environment, then reload/restart your MCP client:

```bash
git pull && uv sync
```

### Uninstall

There is currently no `agent-tracker-uninstall` CLI command. Remove the integration manually:

1. **Remove the MCP server entry** — delete the `"agent-tracker"` object from `mcpServers` in your client config (or restore from the `.bak` backup created during install):
   - **Antigravity**: `~/.gemini/config/mcp_config.json`
   - **Cursor**: `~/.cursor/mcp.json`
   - **Claude Desktop**:
     - Linux: `~/.config/Claude/claude_desktop_config.json`
     - macOS: `~/Library/Application Support/Claude/claude_desktop_config.json`
     - Windows: `%APPDATA%\Claude\claude_desktop_config.json`

2. **Remove the global dashboard launcher**:
   - **Linux / macOS**: `rm -f ~/.local/bin/agent-tracker-dashboard`
   - **Windows**: delete `agent-tracker-dashboard.cmd` and `agent-tracker-dashboard.py` from `%USERPROFILE%\.local\bin`

3. **Remove the Agent Tracker rules block** — delete everything from `<!-- AGENT_TRACKER_START -->` through `<!-- AGENT_TRACKER_END -->` in `~/.gemini/GEMINI.md` (or in `.cursorrules` / `CLAUDE.md` if you added it manually).

4. **Clear the `uv` cache and reload your MCP client**:

```bash
uv cache clean --force agent-tracker-mcp
```

> [!NOTE]
> If you used a local clone (`--local`), you can also delete the cloned repository directory once the MCP config entry is removed.

## Architecture

```mermaid
flowchart LR
    A["MCP Session 1 (Hub)"] -->|stdio JSON-RPC| B["TrackerRuntime Hub"]
    C["MCP Session N (Client)"] -->|POST /api/rpc| B
    B --> D[("WorkflowStore")]
    B -->|"GET /events (SSE)"| E["Web Dashboard (agent-tracker.localhost:8765)"]
    B -->|"GET / & /api/state"| E
```

### Project Structure

```text
agent-tracker-mcp/
├── .agents/skills/local-mcp-test/
│   └── SKILL.md             # Local dev/test switch workflow skill
├── .github/workflows/
│   └── ci.yml               # GitHub Actions test & syntax matrix (Python 3.10–3.14)
├── src/agent_tracker_mcp/
│   ├── __init__.py          # MCP tool definitions & CLI entrypoints (main, open_ui)
│   ├── installer.py         # Auto-installer CLI (agent-tracker-install)
│   ├── server.py            # Hub/Client runtime, ThreadingHTTPServer & SSE stream
│   ├── state.py             # Thread-safe WorkflowStore & file activity state
│   └── static/
│       └── dashboard.html   # Single-file Node Graph web dashboard
├── tests/
│   ├── test_dashboard_chrome_cdp.mjs # Headless Chrome CDP real DOM checks
│   └── test_tracker.py      # Unit, Hub/Client runtime, and installer tests
├── LICENSE                  # MIT license
├── pyproject.toml           # Hatchling build config, metadata & project scripts
└── uv.lock                  # Reproducible dependency lockfile
```

## MCP Tools

| Tool | Description | Key Arguments |
| :--- | :--- | :--- |
| `init_workflow` | Initialize a new workflow and return a compact `ok <id>` response | `t`, `st`, `ag` |
| `update_step` | Update step status (auto-completes prior running/pending steps), agent role, and active file | `i`, `s`, `d`, `ag`, `f`, `a`, `pa` |
| `report_file_activity` | Log granular file/research ops (`read`, `edit`, `write`, `search`, `research`, `delete`) | `ag`, `a`, `f`, `d`, `pa`, `i` |
| `add_step` | Dynamically insert a new pending step into the workflow | `t`, `ag`, `after` |
| `log_event` | Append a structured event (`info`, `success`, `warn`, `error`) | `m`, `lv`, `ag` |
| `finish_workflow` | Mark a workflow as `done` or `error` and record duration | `s`, `d`, `wf` |
| `get_workflow_state` | Retrieve compact workflow JSON (latest 5 logs/activities by default, stripped internal timestamps) | `wf` |

## Configuration

Customize runtime behavior via environment variables in your MCP server `env` block:

| Variable | Default | Description |
| :--- | :--- | :--- |
| `AGENT_TRACKER_HOST` | `127.0.0.1` | Bind address for the Hub HTTP/SSE server |
| `AGENT_TRACKER_DISPLAY_HOST` | `agent-tracker.localhost` | Hostname displayed in tool output and opened by `agent-tracker-dashboard` |
| `AGENT_TRACKER_PORT` | `8765` | Port for the Hub HTTP/SSE server |
| `AGENT_TRACKER_SSE_HEARTBEAT` | `15.0` | SSE keep-alive ping interval in seconds (minimum `1.0`) |
| `AGENT_TRACKER_OPEN_BROWSER` | *(unset)* | Set to `1`, `true`, or `yes` to auto-open the dashboard on Hub start |
| `AGENT_TRACKER_SKIP_UPDATE_CHECK` | *(unset)* | Set to `1`, `true`, or `yes` to disable the startup GitHub commit check |

> [!IMPORTANT]
> If you change `AGENT_TRACKER_PORT` or `AGENT_TRACKER_DISPLAY_HOST`, export the same variables in your shell so `agent-tracker-dashboard` opens the matching URL.

## Testing

Run the test suite with `uv`:

```bash
uv run python -m unittest discover -s tests -v
```
