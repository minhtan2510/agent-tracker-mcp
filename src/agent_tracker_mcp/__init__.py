"""MCP entrypoint for the Antigravity Agent Tracker server."""

from __future__ import annotations

import json
import os
import threading
import webbrowser
from mcp.server.mcpserver import Context, MCPServer

from agent_tracker_mcp.server import TrackerRuntime, get_dashboard_url
from agent_tracker_mcp.state import (
    DEFAULT_AGENT_NAME,
    VALID_FILE_ACTIONS,
    VALID_LOG_LEVELS,
    VALID_STEP_STATUSES,
    VALID_WORKFLOW_STATUSES,
)

MCP_SERVER_INSTRUCTIONS = (
    "Track execution on ANY task that invokes tools: call init_workflow(t, st) as the "
    "first tool call before reading/editing files or running commands, update step status "
    "with update_step(i, s, ...) as you progress, and call finish_workflow(s='done'|'error') "
    "before your final reply. Skip only for pure text answers with zero tool calls. "
    "For subagents or /swarm workers, call set_agent_status(ag, s, pa='Main Agent', d?, wf?) "
    "to register/update each worker (or pass wf='<wf_id>' and pa='<Parent>' in worker prompts). "
    "If a tracker call fails, report the error briefly in one line and continue the task."
)

mcp = MCPServer("agent-tracker", instructions=MCP_SERVER_INSTRUCTIONS)
runtime = TrackerRuntime()

_session_lock = threading.Lock()
_current_workflow_id: str | None = None
_runtime_started = False
_url_announced = False


def _ensure_started() -> None:
    """Ensure the Hub/Client runtime has initialized before handling tool calls."""
    global _runtime_started
    with _session_lock:
        if not _runtime_started:
            runtime.start()
            _runtime_started = True


def _resolve_target_workflow_id(workflow_id: str) -> str | None:
    """Resolve explicit workflow_id or fall back to this session's current workflow."""
    cleaned = workflow_id.strip() if workflow_id else ""
    if cleaned:
        return cleaned
    with _session_lock:
        return _current_workflow_id


def _extract_client_metadata(ctx: Context | None) -> tuple[str, str]:
    """Read connected MCP client name and version from handshake or safe env hints."""
    name = ""
    version = ""
    if ctx is not None:
        try:
            session = ctx.session
        except Exception:
            session = None
        if session is not None:
            client_params = getattr(session, "client_params", None)
            if client_params is not None:
                client_info = getattr(client_params, "client_info", None) or getattr(
                    client_params, "clientInfo", None
                )
                if client_info is not None:
                    name = str(getattr(client_info, "name", "") or "").strip()
                    version = str(getattr(client_info, "version", "") or "").strip()

    lower_name = name.lower()
    if not name or (
        "vscode" in lower_name
        or "visual studio" in lower_name
        or "language_server" in lower_name
        or "langserver" in lower_name
    ):
        if os.environ.get("ANTIGRAVITY_AGENT") or os.environ.get("ANTIGRAVITY_LS_ADDRESS"):
            return "antigravity", version or os.environ.get("ANTIGRAVITY_LS_VERSION", "").strip()
        if os.environ.get("CURSOR_TRACE_ID") or os.environ.get("CURSOR_CLI"):
            return "cursor", version
        if os.environ.get("WINDSURF_IPC_HOOK") or os.environ.get("CODEIUM_EDITOR"):
            return "windsurf", version
        if os.environ.get("CLAUDECODE") or os.environ.get("CLAUDE_CODE_ENTRYPOINT"):
            return "claude-code", version
        if os.environ.get("GEMINI_CLI"):
            return "gemini-cli", version
        if os.environ.get("CODEX_SANDBOX") or os.environ.get("CODEX_THREAD_ID"):
            return "codex", version
    return name, version


@mcp.tool()
def init_workflow(
    t: str,
    st: list[str],
    ag: str = DEFAULT_AGENT_NAME,
    ctx: Context | None = None,
) -> str:
    """Start workflow and return wf_id. t=title, st=step titles, ag=default agent."""
    global _current_workflow_id, _url_announced
    _ensure_started()
    client_name, client_version = _extract_client_metadata(ctx)
    try:
        result = runtime.call(
            "init_workflow",
            {
                "t": t,
                "st": st,
                "ag": ag,
                "cl": client_name,
                "cv": client_version,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    wf_id = result["workflow_id"]
    with _session_lock:
        _current_workflow_id = wf_id
        include_url = not _url_announced
        if include_url:
            _url_announced = True

    return f"ok {wf_id} ({runtime.dashboard_url})" if include_url else f"ok {wf_id}"


@mcp.tool()
def update_step(
    i: int,
    s: str,
    d: str = "",
    ag: str = "",
    f: str = "",
    a: str = "",
    pa: str = "",
    wf: str = "",
) -> str:
    """Update step i (1-based). s=pending|running|done|error|skipped, d=detail, ag=agent, f=file, a=read|edit|write|search|research|delete, pa=parent, wf=optional workflow_id."""
    _ensure_started()
    normalized_status = s.strip().lower()
    if normalized_status not in VALID_STEP_STATUSES:
        return f"err: s must be one of {VALID_STEP_STATUSES}"

    normalized_action = a.strip().lower()
    if normalized_action:
        if normalized_action not in VALID_FILE_ACTIONS:
            return f"err: a must be one of {VALID_FILE_ACTIONS}"
        if not f.strip():
            return "err: f is required when a is provided"

    target_wf_id = _resolve_target_workflow_id(wf)
    try:
        runtime.call(
            "update_step",
            {
                "wf": target_wf_id,
                "i": i,
                "s": normalized_status,
                "d": d,
                "ag": ag,
                "pa": pa,
                "f": f,
                "a": normalized_action,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    return "ok"


@mcp.tool()
def report_file_activity(
    ag: str,
    a: str,
    f: str,
    d: str = "",
    pa: str = "",
    i: int | None = None,
    wf: str = "",
) -> str:
    """Log file/research op. ag=agent, a=read|edit|write|search|research|delete, f=file/query, d=note, pa=parent, i=step, wf=optional workflow_id."""
    _ensure_started()
    normalized_action = a.strip().lower()
    if normalized_action not in VALID_FILE_ACTIONS:
        return f"err: a must be one of {VALID_FILE_ACTIONS}"
    if not f.strip():
        return "err: f empty"

    target_wf_id = _resolve_target_workflow_id(wf)
    try:
        runtime.call(
            "report_file_activity",
            {
                "wf": target_wf_id,
                "ag": ag,
                "a": normalized_action,
                "f": f,
                "d": d,
                "pa": pa,
                "i": i,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    return "ok"


@mcp.tool()
def add_step(
    t: str,
    ag: str = "",
    after: int | None = None,
    pa: str = "",
    wf: str = "",
) -> str:
    """Insert pending step. t=title, ag=agent, after=1-based index (0=start, None=end), pa=parent, wf=optional workflow_id."""
    _ensure_started()
    target_wf_id = _resolve_target_workflow_id(wf)
    try:
        step = runtime.call(
            "add_step",
            {
                "wf": target_wf_id,
                "t": t,
                "ag": ag,
                "after": after,
                "pa": pa,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    return f"ok #{step['id']}"


@mcp.tool()
def set_agent_status(
    ag: str,
    s: str,
    pa: str = "",
    d: str = "",
    wf: str = "",
) -> str:
    """Register or update an agent node without creating a step. ag=agent, s=pending|running|done|error|skipped, pa=parent, d=detail, wf=optional workflow_id."""
    _ensure_started()
    if not ag.strip():
        return "err: ag empty"
    normalized_status = s.strip().lower()
    if normalized_status not in VALID_STEP_STATUSES:
        return f"err: s must be one of {VALID_STEP_STATUSES}"

    target_wf_id = _resolve_target_workflow_id(wf)
    try:
        runtime.call(
            "set_agent_status",
            {
                "wf": target_wf_id,
                "ag": ag,
                "s": normalized_status,
                "pa": pa,
                "d": d,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    return "ok"


@mcp.tool()
def log_event(
    m: str,
    lv: str = "info",
    ag: str = "",
    wf: str = "",
) -> str:
    """Append log. m=text, lv=info|success|warn|error, ag=agent, wf=optional workflow_id."""
    _ensure_started()
    normalized_level = lv.strip().lower()
    if normalized_level not in VALID_LOG_LEVELS:
        return f"err: lv must be one of {VALID_LOG_LEVELS}"

    target_wf_id = _resolve_target_workflow_id(wf)
    try:
        runtime.call(
            "log_event",
            {
                "wf": target_wf_id,
                "m": m,
                "lv": normalized_level,
                "ag": ag,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    return "ok"


@mcp.tool()
def finish_workflow(
    s: str = "done",
    d: str = "",
    wf: str = "",
) -> str:
    """Finalize workflow. s=done|error, d=summary, wf=optional workflow_id."""
    _ensure_started()
    normalized_status = s.strip().lower()
    finish_statuses = tuple(st for st in VALID_WORKFLOW_STATUSES if st != "running")
    if normalized_status not in finish_statuses:
        return f"err: s must be one of {finish_statuses}"

    target_wf_id = _resolve_target_workflow_id(wf)
    try:
        res = runtime.call(
            "finish_workflow",
            {
                "wf": target_wf_id,
                "s": normalized_status,
                "d": d,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    duration = res.get("duration_sec")
    dur_suffix = f" {duration}s" if duration is not None else ""
    return f"ok {res['status']}{dur_suffix}"


@mcp.tool()
def get_workflow_state(
    wf: str = "",
) -> str:
    """Get compact workflow JSON (latest 5 logs/activities). wf=optional workflow_id."""
    _ensure_started()
    target_wf_id = _resolve_target_workflow_id(wf)
    try:
        state = runtime.call(
            "get_workflow_state",
            {
                "wf": target_wf_id,
                "max_logs": 5,
                "max_activities": 5,
                "strip_internal_ts": True,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    if state is None:
        return "none"
    return json.dumps(state, ensure_ascii=False, separators=(",", ":"))


def main() -> None:
    """Start the Hub/Client runtime and run the MCP stdio transport."""
    _ensure_started()
    mcp.run(transport="stdio")


def open_ui() -> None:
    """Open the Agent Tracker dashboard in the default web browser."""
    url = get_dashboard_url()
    print(f"Opening Agent Tracker Dashboard: {url}")
    webbrowser.open(url)


if __name__ == "__main__":
    main()
