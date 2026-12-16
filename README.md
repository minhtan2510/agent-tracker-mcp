# agent-tracker-mcp

Real-time Node Graph and workflow progress dashboard MCP server for coding agents. It streams live workflow steps, subagent hierarchies, and granular activities (`read`, `edit`, `write`, `search`, `research`, `delete`) to a local web dashboard with zero external dependencies beyond the `mcp` SDK.

## Features

- **4-Layer Live Node Graph**: Visualizes `MainAgent` → `Subagent` → `Step` → `Activity` cards (`READ`, `EDIT`, `WRITE`, `SEARCH`, `RESEARCH`, `DELETE`) as an interactive SVG Bezier graph with animated dashed edges for active work and collapsible per-step activity branches.
- **Conversation Accordion Sidebar**: Groups related workflows by `conversation_id` (or automatically per runtime session) into collapsible sidebar sections.
- **Granular File & Research Activity**: Tracks which agent is reading, editing, writing, searching, researching, or deleting files in real time via `update_step` and `report_file_activity`, with automatic step association and deduplication.
- **Token- & Performance-Optimized**: Compact tool schemas/responses, auto-completion of prior running steps when advancing, compact state slicing, and zero-deepcopy SSE broadcasting (skipped automatically when no browser tabs are connected).
- **Multi-Session Hub/Client Runtime**: The first MCP process binds the HTTP/SSE server as the **Hub**; additional concurrent agent sessions automatically run in **Client** mode and forward RPCs to the same dashboard.
- **Zero-Config Installer**: `agent-tracker-install` detects Antigravity, Cursor, and Claude Desktop configs, creates a `.bak` backup before merging, and installs a global `agent-tracker-dashboard` command.

## Prerequisites

- Python `>= 3.10`
- [`uv`](https://docs.astral.sh/uv/) (recommended for `uvx` / `uv run` installation)

## Quick Start

### 1. Auto-install into your MCP client

Run the installer directly from GitHub with `uvx` to detect Antigravity, Cursor, or Claude Desktop configurations, append the `agent-tracker` entry, and install `agent-tracker-dashboard` into `~/.local/bin`:

```bash
uvx --from git+https://github.com/minhtan2510/gemini-agent-tracker agent-tracker-install
```

> [!TIP]
> Pass `--yes` (`-y`) for non-interactive mode, `--dry-run` to preview changes without writing files, or `--config <path>` to target a specific JSON config file.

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
        "agent-tracker-mcp @ git+https://github.com/minhtan2510/gemini-agent-tracker",
        "agent-tracker-mcp"
      ]
    }
  }
}
```

For local development:

```bash
git clone https://github.com/minhtan2510/gemini-agent-tracker.git
cd gemini-agent-tracker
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
├── src/agent_tracker_mcp/
│   ├── __init__.py          # MCP tool definitions & CLI entrypoints (main, open_ui)
│   ├── installer.py         # Auto-installer CLI (agent-tracker-install)
│   ├── server.py            # Hub/Client runtime, ThreadingHTTPServer & SSE stream
│   ├── state.py             # Thread-safe WorkflowStore & file activity state
│   └── static/
│       └── dashboard.html   # Single-file Node Graph web dashboard
├── tests/
│   └── test_tracker.py      # Unit, Hub/Client runtime, and installer tests
├── pyproject.toml           # Hatchling build config & project scripts
└── uv.lock                  # Reproducible dependency lockfile
```

## MCP Tools

| Tool | Description | Key Arguments |
| :--- | :--- | :--- |
| `init_workflow` | Initialize a new workflow and return a compact `ok <id>` response | `task_title`, `step_titles`, `default_agent`, `conversation_id`, `conversation_title` |
| `update_step` | Update step status (auto-completes prior running steps), agent role, and active file | `step_index`, `status`, `detail`, `agent_name`, `parent_agent`, `active_file`, `file_action` |
| `report_file_activity` | Log granular file/research ops (`read`, `edit`, `write`, `search`, `research`, `delete`) | `agent_name`, `action`, `file_path`, `detail`, `parent_agent`, `step_index` |
| `add_step` | Dynamically insert a new pending step into the workflow | `title`, `agent_name`, `after_step` |
| `log_event` | Append a structured event (`info`, `success`, `warn`, `error`) | `message`, `level`, `agent_name` |
| `finish_workflow` | Mark a workflow as `done` or `error` and record duration | `status`, `summary` |
| `get_workflow_state` | Retrieve compact workflow JSON (latest 5 logs/activities by default, stripped internal timestamps) | `workflow_id`, `max_logs`, `max_activities` |

## Configuration

Customize runtime behavior via environment variables in your MCP server `env` block:

| Variable | Default | Description |
| :--- | :--- | :--- |
| `AGENT_TRACKER_HOST` | `127.0.0.1` | Bind address for the Hub HTTP/SSE server |
| `AGENT_TRACKER_DISPLAY_HOST` | `agent-tracker.localhost` | Hostname displayed in tool output and opened by `agent-tracker-dashboard` |
| `AGENT_TRACKER_PORT` | `8765` | Port for the Hub HTTP/SSE server |
| `AGENT_TRACKER_SSE_HEARTBEAT` | `15.0` | SSE keep-alive ping interval in seconds (minimum `1.0`) |
| `AGENT_TRACKER_OPEN_BROWSER` | *(unset)* | Set to `1`, `true`, or `yes` to auto-open the dashboard on Hub start |

> [!IMPORTANT]
> If you change `AGENT_TRACKER_PORT` or `AGENT_TRACKER_DISPLAY_HOST`, export the same variables in your shell so `agent-tracker-dashboard` opens the matching URL.

## Testing

Run the test suite with `uv`:

```bash
uv run python -m unittest discover -s tests -v
```
