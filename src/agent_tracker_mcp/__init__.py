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
    task_title: str,
    step_titles: list[str],
    default_agent: str = "MainAgent",
    conversation_id: str = "",
    conversation_title: str = "",
) -> str:
    """Start a workflow and return workflow_id.

    Args:
        task_title: Task title.
        step_titles: Ordered step titles.
        default_agent: Default agent role.
        conversation_id: Optional conversation ID for sidebar grouping.
        conversation_title: Optional sidebar group label.
    """
    global _current_workflow_id
    _ensure_started()
    try:
        result = runtime.call(
            "init_workflow",
            {
                "task_title": task_title,
                "step_titles": step_titles,
                "default_agent": default_agent,
                "conversation_id": conversation_id,
                "conversation_title": conversation_title,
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
    step_index: int,
    status: str,
    detail: str = "",
    agent_name: str = "",
    workflow_id: str = "",
    parent_agent: str = "",
    active_file: str = "",
    file_action: str = "",
) -> str:
    """Update step status (auto-completes prior running steps when starting a new step).

    Args:
        step_index: 1-based step index.
        status: pending|running|done|error|skipped.
        detail: Short progress note.
        agent_name: Agent/subagent role.
        workflow_id: Optional workflow ID.
        parent_agent: Optional parent agent name.
        active_file: Optional active file path.
        file_action: Optional read|edit|write|search|research|delete.
    """
    _ensure_started()
    if status not in VALID_STEP_STATUSES:
        return f"err: status must be one of {VALID_STEP_STATUSES}"

    if active_file.strip() and file_action.strip():
        normalized_action = file_action.strip().lower()
        if normalized_action not in VALID_FILE_ACTIONS:
            return f"err: file_action must be one of {VALID_FILE_ACTIONS}"

    target_wf_id = _resolve_target_workflow_id(workflow_id)
    try:
        runtime.call(
            "update_step",
            {
                "workflow_id": target_wf_id,
                "step_index": step_index,
                "status": status,
                "detail": detail,
                "agent_name": agent_name,
                "parent_agent": parent_agent,
                "active_file": active_file,
                "file_action": file_action,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    return "ok"


@mcp.tool()
def report_file_activity(
    agent_name: str,
    action: str,
    file_path: str,
    detail: str = "",
    parent_agent: str = "",
    workflow_id: str = "",
    step_index: int | None = None,
) -> str:
    """Record a file/research operation for an agent.

    Args:
        agent_name: Agent/subagent name.
        action: read|edit|write|search|research|delete.
        file_path: Target file or query/topic.
        detail: Short note.
        parent_agent: Optional parent agent name.
        workflow_id: Optional workflow ID.
        step_index: Optional 1-based step index.
    """
    _ensure_started()
    normalized_action = action.strip().lower()
    if normalized_action not in VALID_FILE_ACTIONS:
        return f"err: action must be one of {VALID_FILE_ACTIONS}"
    if not file_path.strip():
        return "err: file_path empty"

    target_wf_id = _resolve_target_workflow_id(workflow_id)
    try:
        runtime.call(
            "report_file_activity",
            {
                "workflow_id": target_wf_id,
                "agent_name": agent_name,
                "action": normalized_action,
                "file_path": file_path,
                "detail": detail,
                "parent_agent": parent_agent,
                "step_index": step_index,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    return "ok"


@mcp.tool()
def add_step(
    title: str,
    agent_name: str = "",
    after_step: int | None = None,
    workflow_id: str = "",
) -> str:
    """Insert a pending step.

    Args:
        title: Step title.
        agent_name: Optional agent role.
        after_step: 1-based index after which to insert (0=start, None=end).
        workflow_id: Optional workflow ID.
    """
    _ensure_started()
    target_wf_id = _resolve_target_workflow_id(workflow_id)
    try:
        step = runtime.call(
            "add_step",
            {
                "workflow_id": target_wf_id,
                "title": title,
                "agent_name": agent_name,
                "after_step": after_step,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    return f"ok #{step['id']}"


@mcp.tool()
def log_event(
    message: str,
    level: str = "info",
    agent_name: str = "",
    workflow_id: str = "",
) -> str:
    """Append a workflow log entry.

    Args:
        message: Log text.
        level: info|success|warn|error.
        agent_name: Optional agent role.
        workflow_id: Optional workflow ID.
    """
    _ensure_started()
    if level not in VALID_LOG_LEVELS:
        return f"err: level must be one of {VALID_LOG_LEVELS}"

    target_wf_id = _resolve_target_workflow_id(workflow_id)
    try:
        runtime.call(
            "log_event",
            {
                "workflow_id": target_wf_id,
                "message": message,
                "level": level,
                "agent_name": agent_name,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    return "ok"


@mcp.tool()
def finish_workflow(
    status: str = "done",
    summary: str = "",
    workflow_id: str = "",
) -> str:
    """Finalize a workflow.

    Args:
        status: done|error.
        summary: Optional summary.
        workflow_id: Optional workflow ID.
    """
    _ensure_started()
    target_wf_id = _resolve_target_workflow_id(workflow_id)
    try:
        wf = runtime.call(
            "finish_workflow",
            {
                "workflow_id": target_wf_id,
                "status": status,
                "summary": summary,
            },
        )
    except Exception as exc:
        return f"err: {exc}"

    return f"ok {wf['status']} {wf.get('duration_sec')}s"


@mcp.tool()
def get_workflow_state(
    workflow_id: str = "",
    max_logs: int = 5,
    max_activities: int = 5,
) -> str:
    """Get compact workflow JSON (latest 5 logs/activities by default).

    Args:
        workflow_id: Optional workflow ID.
        max_logs: Max recent logs to include.
        max_activities: Max recent file activities to include.
    """
    _ensure_started()
    target_wf_id = _resolve_target_workflow_id(workflow_id)
    try:
        state = runtime.call(
            "get_workflow_state",
            {
                "workflow_id": target_wf_id,
                "max_logs": max_logs,
                "max_activities": max_activities,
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
