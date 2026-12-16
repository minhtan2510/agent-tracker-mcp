"""MCP entrypoint for the Antigravity Agent Tracker server."""

from __future__ import annotations

import json
import os
import threading
import webbrowser
from mcp.server.mcpserver import MCPServer

from agent_tracker_mcp.server import DEFAULT_DISPLAY_HOST, DEFAULT_PORT, TrackerRuntime
from agent_tracker_mcp.state import VALID_FILE_ACTIONS, VALID_LOG_LEVELS, VALID_STEP_STATUSES

mcp = MCPServer("agent-tracker")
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


@mcp.tool()
def init_workflow(
    t: str,
    st: list[str],
    ag: str = "MainAgent",
) -> str:
    """Start workflow and return wf_id. t=title, st=step titles, ag=default agent."""
    global _current_workflow_id
    _ensure_started()
    try:
        result = runtime.call(
            "init_workflow",
            {
                "t": t,
                "st": st,
                "ag": ag,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    wf_id = result["workflow_id"]
    with _session_lock:
        _current_workflow_id = wf_id
        include_url = not _url_announced
        if include_url:
            globals()["_url_announced"] = True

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
) -> str:
    """Update step i (1-based). s=pending|running|done|error|skipped, d=detail, ag=agent, f=file, a=read|edit|write|search|research|delete, pa=parent."""
    _ensure_started()
    if s not in VALID_STEP_STATUSES:
        return f"err: s must be one of {VALID_STEP_STATUSES}"

    if f.strip() and a.strip():
        normalized_action = a.strip().lower()
        if normalized_action not in VALID_FILE_ACTIONS:
            return f"err: a must be one of {VALID_FILE_ACTIONS}"

    target_wf_id = _resolve_target_workflow_id("")
    try:
        runtime.call(
            "update_step",
            {
                "wf": target_wf_id,
                "i": i,
                "s": s,
                "d": d,
                "ag": ag,
                "pa": pa,
                "f": f,
                "a": a,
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
) -> str:
    """Log file/research op. ag=agent, a=read|edit|write|search|research|delete, f=file/query, d=note, pa=parent, i=step."""
    _ensure_started()
    normalized_action = a.strip().lower()
    if normalized_action not in VALID_FILE_ACTIONS:
        return f"err: a must be one of {VALID_FILE_ACTIONS}"
    if not f.strip():
        return "err: f empty"

    target_wf_id = _resolve_target_workflow_id("")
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
) -> str:
    """Insert pending step. t=title, ag=agent, after=1-based index (0=start, None=end)."""
    _ensure_started()
    target_wf_id = _resolve_target_workflow_id("")
    try:
        step = runtime.call(
            "add_step",
            {
                "wf": target_wf_id,
                "t": t,
                "ag": ag,
                "after": after,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    return f"ok #{step['id']}"


@mcp.tool()
def log_event(
    m: str,
    lv: str = "info",
    ag: str = "",
) -> str:
    """Append log. m=text, lv=info|success|warn|error, ag=agent."""
    _ensure_started()
    if lv not in VALID_LOG_LEVELS:
        return f"err: lv must be one of {VALID_LOG_LEVELS}"

    target_wf_id = _resolve_target_workflow_id("")
    try:
        runtime.call(
            "log_event",
            {
                "wf": target_wf_id,
                "m": m,
                "lv": lv,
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
    target_wf_id = _resolve_target_workflow_id(wf)
    try:
        res = runtime.call(
            "finish_workflow",
            {
                "wf": target_wf_id,
                "s": s,
                "d": d,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    return f"ok {res['status']} {res.get('duration_sec')}s"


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
    host = os.environ.get("AGENT_TRACKER_DISPLAY_HOST", "").strip() or DEFAULT_DISPLAY_HOST
    raw_port = os.environ.get("AGENT_TRACKER_PORT", str(DEFAULT_PORT)).strip()
    try:
        port = int(raw_port)
    except ValueError:
        port = DEFAULT_PORT
    url = f"http://{host}:{port}"
    print(f"Opening Agent Tracker Dashboard: {url}")
    webbrowser.open(url)


if __name__ == "__main__":
    main()
