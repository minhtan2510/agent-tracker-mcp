# Agent Tracker MCP — Workspace Rules

## Dashboard Graph & CSS Sizing Invariant
- `src/agent_tracker_mcp/static/dashboard.html` positions graph nodes from JS height estimates in `estHeight(n)` (`NODE_H_EST`, `ACTION_H_EST`).
- Keep CSS card sizing (`.node-card`, `.node-action-card`, `min-height`, `flex`, padding, line-clamp) strictly in sync with `estHeight(n)`. Never introduce CSS `min-height` or flex stretching (`flex: 1`) that causes rendered DOM height to exceed `estHeight(n)`, or adjacent cards will overlap.
- Whenever a card variant shows/hides rows (e.g., `.node-step`, `.node-file`, detail lines), update `estHeight(n)` in the same edit.

## UI Redesign Workflow
- For non-trivial visual changes to `dashboard.html` (card layout, panel controls, branch handles), create 3–5 interactive standalone HTML drafts in the conversation scratch directory for user selection before editing production code.
- Apply `/apple-design` HIG guidelines for layout chrome, toolbars, hit targets, contrast, and keyboard accessibility.

## Reload Boundary & Verification
- `TrackerRuntime._load_dashboard_html()` loads `dashboard.html` from disk with `Cache-Control: no-store`: HTML/CSS/JS edits appear on browser reload (`F5`) without restarting the MCP server. Python edits require an MCP server restart.
- After every code edit, verify both:
  1. `uv run python -m unittest discover -s tests -v`
  2. Embedded `<script>` syntax check via `node --check` when `dashboard.html` is modified.
- Keep track if `~/.gemini/config/mcp_config.json` is temporarily pointed at `.venv` for local testing so it is restored to the GitHub `uv run` entry upon release.
