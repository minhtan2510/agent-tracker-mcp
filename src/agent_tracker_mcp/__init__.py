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
    """Initialize a new workflow with ordered steps on the Web Dashboard.

    Args:
        task_title: High-level title of the task being executed.
        step_titles: Ordered list of step titles (e.g., ["Analyze", "Implement", "Test"]).
        default_agent: Default agent role assigned to steps.
        conversation_id: Optional conversation/thread ID to group related workflows in the sidebar.
        conversation_title: Optional human-readable label for the conversation group.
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
        return f"Error initializing workflow: {exc}"

    wf_id = result["workflow_id"]
    with _session_lock:
        _current_workflow_id = wf_id

    mode = "Hub" if runtime.is_hub else "Client"
    return (
        f"Initialized workflow '{wf_id}' ({mode} mode) at {runtime.dashboard_url} "
        f"with {len(step_titles)} steps."
    )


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
    """Update the status and detail of a workflow step in real time.

    Args:
        step_index: 1-based index of the step to update.
        status: New status; must be one of 'pending', 'running', 'done', 'error', 'skipped'.
        detail: Short description of current progress or outcome.
        agent_name: Role or sub-agent name handling this step.
        workflow_id: Optional workflow ID; defaults to the active session workflow.
        parent_agent: Optional parent agent name for subagent hierarchy edges.
        active_file: Optional file path currently being accessed by this agent.
        file_action: Optional file action ('read', 'edit', 'write', 'search', 'delete').
    """
    _ensure_started()
    if status not in VALID_STEP_STATUSES:
        return f"Error: status must be one of {VALID_STEP_STATUSES}."

    if active_file.strip() and file_action.strip():
        normalized_action = file_action.strip().lower()
        if normalized_action not in VALID_FILE_ACTIONS:
            return f"Error: file_action must be one of {VALID_FILE_ACTIONS}."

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
        return f"Error updating step: {exc}"

    return f"Updated step {step_index} to '{status}'."


@mcp.tool()
def report_file_activity(
    agent_name: str,
    action: str,
    file_path: str,
    detail: str = "",
    parent_agent: str = "",
    workflow_id: str = "",
) -> str:
    """Report a granular file read/edit/write/search/delete activity for an agent or subagent.

    Args:
        agent_name: Agent or subagent name performing the file operation.
        action: File operation; must be one of 'read', 'edit', 'write', 'search', 'delete'.
        file_path: Path of the file being accessed.
        detail: Optional short description of what the agent is doing with the file.
        parent_agent: Optional parent agent name for subagent hierarchy edges.
        workflow_id: Optional workflow ID; defaults to the active session workflow.
    """
    _ensure_started()
    normalized_action = action.strip().lower()
    if normalized_action not in VALID_FILE_ACTIONS:
        return f"Error: action must be one of {VALID_FILE_ACTIONS}."
    if not file_path.strip():
        return "Error: file_path must not be empty."

    target_wf_id = _resolve_target_workflow_id(workflow_id)
    try:
        entry = runtime.call(
            "report_file_activity",
            {
                "workflow_id": target_wf_id,
                "agent_name": agent_name,
                "action": normalized_action,
                "file_path": file_path,
                "detail": detail,
                "parent_agent": parent_agent,
            },
        )
    except Exception as exc:
        return f"Error reporting file activity: {exc}"

    return f"Recorded [{entry['action'].upper()}] {entry['file_path']} for {entry['agent']}."


@mcp.tool()
def add_step(
    title: str,
    agent_name: str = "",
    after_step: int | None = None,
    workflow_id: str = "",
) -> str:
    """Add a new pending step to the workflow dynamically.

    Args:
        title: Title of the new step.
        agent_name: Optional agent role assigned to the new step.
        after_step: Optional 1-based step index after which to insert (0 inserts at start; None appends).
        workflow_id: Optional workflow ID; defaults to the active session workflow.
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
        return f"Error adding step: {exc}"

    return f"Added step {step['id']}: '{step['title']}'."


@mcp.tool()
def log_event(
    message: str,
    level: str = "info",
    agent_name: str = "",
    workflow_id: str = "",
) -> str:
    """Append a structured log event to the workflow log stream.

    Args:
        message: Log message text.
        level: Log severity; one of 'info', 'success', 'warn', 'error'.
        agent_name: Optional agent role emitting the log.
        workflow_id: Optional workflow ID; defaults to the active session workflow.
    """
    _ensure_started()
    if level not in VALID_LOG_LEVELS:
        return f"Error: level must be one of {VALID_LOG_LEVELS}."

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
        return f"Error logging event: {exc}"

    return f"Logged [{level}] event."


@mcp.tool()
def finish_workflow(
    status: str = "done",
    summary: str = "",
    workflow_id: str = "",
) -> str:
    """Finalize a workflow and record its completion status and total duration.

    Args:
        status: Final workflow status; either 'done' or 'error'.
        summary: Optional completion summary shown on the dashboard.
        workflow_id: Optional workflow ID; defaults to the active session workflow.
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
        return f"Error finishing workflow: {exc}"

    return (
        f"Workflow '{wf['id']}' finished with status '{wf['status']}' "
        f"in {wf.get('duration_sec')}s."
    )


@mcp.tool()
def get_workflow_state(workflow_id: str = "") -> str:
    """Retrieve the current workflow state as JSON for inspection.

    Args:
        workflow_id: Optional workflow ID; defaults to the active session workflow.
    """
    _ensure_started()
    target_wf_id = _resolve_target_workflow_id(workflow_id)
    try:
        state = runtime.call("get_workflow_state", {"workflow_id": target_wf_id})
    except Exception as exc:
        return f"Error reading workflow state: {exc}"

    if state is None:
        return "No workflow initialized yet."
    return json.dumps(state, ensure_ascii=False, indent=2)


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
