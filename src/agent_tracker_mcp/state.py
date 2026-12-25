"""Thread-safe in-memory workflow state store."""

from __future__ import annotations

import copy
import json
import threading
import time
import uuid
from datetime import datetime
from typing import Any

MAX_WORKFLOWS = 50
MAX_LOGS_PER_WORKFLOW = 500
MAX_FILE_ACTIVITIES_PER_WORKFLOW = 300
MAX_STEPS_PER_WORKFLOW = 200
MAX_AGENTS_PER_WORKFLOW = 100
DEFAULT_AGENT_NAME = "Main Agent"

VALID_STEP_STATUSES = ("pending", "running", "done", "error", "skipped")
VALID_LOG_LEVELS = ("info", "success", "warn", "error")
VALID_WORKFLOW_STATUSES = ("running", "done", "error")
VALID_FILE_ACTIONS = ("read", "edit", "write", "search", "research", "delete")

_TERMINAL_STEP_STATUSES = {"done", "error", "skipped"}


def _now_str() -> str:
    """Return local wall-clock time formatted as HH:MM:SS."""
    return datetime.now().strftime("%H:%M:%S")


def _compute_duration(started_ts: float | None, finished_ts: float | None) -> float | None:
    """Compute elapsed seconds between two epoch timestamps."""
    if started_ts is None or finished_ts is None:
        return None
    return round(max(0.0, finished_ts - started_ts), 3)


def _status_to_log_level(status: str) -> str:
    """Map step or workflow status to a structured log level."""
    if status == "done":
        return "success"
    if status == "error":
        return "error"
    if status == "skipped":
        return "warn"
    return "info"


def _close_step(step: dict[str, Any], target_status: str, now_ts: float, now_str: str) -> None:
    """Transition a step into a terminal status and finalize timing fields."""
    step["status"] = target_status
    step["updated_at"] = now_str
    if step.get("detail") == "Waiting...":
        step["detail"] = ""
    if step["started_ts"] is None:
        step["started_ts"] = now_ts
    step["finished_ts"] = now_ts
    step["duration_sec"] = _compute_duration(step["started_ts"], now_ts)


class WorkflowStore:
    """Thread-safe in-memory store for multiple concurrent and historical workflows."""

    def __init__(
        self,
        max_workflows: int = MAX_WORKFLOWS,
        max_logs_per_workflow: int = MAX_LOGS_PER_WORKFLOW,
        max_file_activities_per_workflow: int = MAX_FILE_ACTIVITIES_PER_WORKFLOW,
        max_steps_per_workflow: int = MAX_STEPS_PER_WORKFLOW,
        max_agents_per_workflow: int = MAX_AGENTS_PER_WORKFLOW,
    ) -> None:
        self._lock = threading.RLock()
        self._max_workflows = max(1, max_workflows)
        self._max_logs_per_workflow = max(1, max_logs_per_workflow)
        self._max_file_activities_per_workflow = max(1, max_file_activities_per_workflow)
        self._max_steps_per_workflow = max(1, max_steps_per_workflow)
        self._max_agents_per_workflow = max(1, max_agents_per_workflow)
        # Insertion-ordered dict; newest workflow is placed at the front when initialized.
        self._workflows: dict[str, dict[str, Any]] = {}
        self._active_workflow_id: str | None = None

    def _resolve_agent_name_unlocked(
        self,
        workflow: dict[str, Any],
        raw_name: str,
        *,
        fallback_default: bool = True,
    ) -> str:
        """Resolve an agent identifier, mapping legacy 'MainAgent' when using the default root."""
        default_agent = workflow.get("default_agent", DEFAULT_AGENT_NAME)
        cleaned = (raw_name or "").strip()
        if not cleaned:
            return default_agent if fallback_default else ""
        if cleaned == "MainAgent" and default_agent == DEFAULT_AGENT_NAME:
            return DEFAULT_AGENT_NAME
        return cleaned

    def _ensure_agent_unlocked(
        self,
        workflow: dict[str, Any],
        agent_name: str,
        parent_agent: str = "",
        ts: str | None = None,
    ) -> dict[str, Any]:
        """Ensure an agent node exists in the workflow's agent map and return it."""
        name = self._resolve_agent_name_unlocked(workflow, agent_name)
        parent = self._resolve_agent_name_unlocked(workflow, parent_agent, fallback_default=False)
        if parent == name:
            parent = ""

        agents = workflow.setdefault("agents", {})
        needed_new = (1 if name not in agents else 0) + (
            1 if parent and parent != name and parent not in agents else 0
        )
        if needed_new and (len(agents) + needed_new) > self._max_agents_per_workflow:
            raise ValueError(
                f"Workflow cannot exceed {self._max_agents_per_workflow} agents."
            )

        if parent and parent not in agents:
            self._ensure_agent_unlocked(workflow, parent, ts=ts)

        if name not in agents:
            agents[name] = {
                "name": name,
                "parent": parent or None,
                "status": "pending",
                "current_step_id": None,
                "current_step_title": "",
                "current_detail": "",
                "active_file": "",
                "active_action": "",
                "updated_at": ts or _now_str(),
            }
        elif parent:
            agents[name]["parent"] = parent

        return agents[name]

    def _recompute_agent_status_unlocked(
        self,
        workflow: dict[str, Any],
        agent_name: str,
        now_str: str,
    ) -> None:
        """Recompute an agent's aggregate status from all steps currently assigned to it."""
        agent_rec = workflow.get("agents", {}).get(agent_name)
        if agent_rec is None:
            return
        owned_statuses = [
            s["status"] for s in workflow.get("steps", []) if s["agent"] == agent_name
        ]
        if "running" in owned_statuses:
            agent_rec["status"] = "running"
        elif "error" in owned_statuses:
            agent_rec["status"] = "error"
        elif any(st in ("done", "skipped") for st in owned_statuses):
            agent_rec["status"] = "done"
        else:
            agent_rec["status"] = "pending"
        agent_rec["updated_at"] = now_str

    def _resolve_activity_step_id_unlocked(
        self,
        workflow: dict[str, Any],
        agent_name: str,
        step_id: int | None = None,
    ) -> int | None:
        """Resolve an explicit step_id or infer the currently running step for an activity."""
        steps = workflow.get("steps", [])
        if step_id is not None:
            if 1 <= step_id <= len(steps):
                return step_id
            raise IndexError(f"step_index {step_id} is out of range (1..{len(steps)}).")
        for step in steps:
            if step["status"] == "running" and step["agent"] == agent_name:
                return step["id"]
        return None

    def _append_file_activity_unlocked(
        self,
        workflow: dict[str, Any],
        agent_name: str,
        action: str,
        file_path: str,
        detail: str = "",
        parent_agent: str = "",
        ts: str | None = None,
        step_id: int | None = None,
    ) -> dict[str, Any]:
        """Record a file activity event and update the agent's active file state."""
        ts_str = ts or _now_str()
        clean_path = file_path.strip()
        agent_rec = self._ensure_agent_unlocked(
            workflow,
            agent_name,
            parent_agent=parent_agent,
            ts=ts_str,
        )
        resolved_step_id = self._resolve_activity_step_id_unlocked(
            workflow,
            agent_rec["name"],
            step_id=step_id,
        )
        entry = {
            "id": f"act-{uuid.uuid4().hex[:8]}",
            "ts": ts_str,
            "agent": agent_rec["name"],
            "parent_agent": agent_rec["parent"] or "",
            "step_id": resolved_step_id,
            "action": action,
            "file_path": clean_path,
            "detail": detail.strip() if detail else "",
        }
        activities = workflow.setdefault("file_activities", [])
        activities.append(entry)
        if len(activities) > self._max_file_activities_per_workflow:
            del activities[: len(activities) - self._max_file_activities_per_workflow]

        agent_rec["active_file"] = clean_path
        agent_rec["active_action"] = action
        agent_rec["updated_at"] = ts_str
        if detail and detail.strip():
            agent_rec["current_detail"] = detail.strip()
        if workflow.get("status") == "running" and agent_rec["status"] == "pending":
            agent_rec["status"] = "running"

        return entry

    def _append_log(
        self,
        workflow: dict[str, Any],
        message: str,
        level: str = "info",
        agent_name: str = "",
        ts: str | None = None,
    ) -> None:
        """Append a structured log entry while enforcing the per-workflow cap."""
        entry = {
            "ts": ts or _now_str(),
            "level": level if level in VALID_LOG_LEVELS else "info",
            "agent": agent_name or workflow.get("default_agent", DEFAULT_AGENT_NAME),
            "message": message,
        }
        logs = workflow["logs"]
        logs.append(entry)
        if len(logs) > self._max_logs_per_workflow:
            del logs[: len(logs) - self._max_logs_per_workflow]

    def _resolve_workflow_unlocked(self, workflow_id: str | None) -> dict[str, Any]:
        """Resolve a workflow by ID, falling back to the active workflow."""
        target_id = workflow_id or self._active_workflow_id
        if not target_id or target_id not in self._workflows:
            raise KeyError("No matching workflow found. Call init_workflow first.")
        return self._workflows[target_id]

    def _summarize_workflow(self, workflow: dict[str, Any], *, deepcopy_data: bool = True) -> dict[str, Any]:
        """Build a copy or shallow view of a workflow including derived counters."""
        data = copy.deepcopy(workflow) if deepcopy_data else dict(workflow)
        steps = data["steps"]
        done_count = sum(1 for s in steps if s["status"] in ("done", "skipped"))
        error_count = sum(1 for s in steps if s["status"] == "error")
        running_count = sum(1 for s in steps if s["status"] == "running")
        data["total_steps"] = len(steps)
        data["completed_steps"] = done_count
        data["error_steps"] = error_count
        data["running_steps"] = running_count
        return data

    def init_workflow(
        self,
        task_title: str,
        step_titles: list[str],
        default_agent: str = DEFAULT_AGENT_NAME,
        workflow_id: str | None = None,
        conversation_id: str = "",
        conversation_title: str = "",
        client_name: str = "",
        client_version: str = "",
    ) -> tuple[str, dict[str, Any]]:
        """Initialize a new workflow and set it as active."""
        if not isinstance(task_title, str) or not task_title.strip():
            raise ValueError("task_title must be a non-empty string.")
        if not isinstance(step_titles, (list, tuple)) or not step_titles:
            raise ValueError("step_titles must be a non-empty list of step titles.")
        if any(not isinstance(title, str) or not title.strip() for title in step_titles):
            raise ValueError("Each item in step_titles must be a non-empty string.")
        cleaned_titles = [title.strip() for title in step_titles]
        if len(cleaned_titles) > self._max_steps_per_workflow:
            raise ValueError(
                f"Workflow cannot exceed {self._max_steps_per_workflow} steps."
            )

        now_str = _now_str()
        now_ts = time.time()
        wf_id = (workflow_id or "").strip() or f"wf-{uuid.uuid4().hex[:8]}"
        agent = (default_agent or "").strip() or DEFAULT_AGENT_NAME

        steps = [
            {
                "id": i + 1,
                "agent": agent,
                "title": title,
                "status": "pending",
                "detail": "Waiting...",
                "updated_at": now_str,
                "started_ts": None,
                "finished_ts": None,
                "duration_sec": None,
                "active_file": "",
                "file_action": "",
            }
            for i, title in enumerate(cleaned_titles)
        ]

        workflow = {
            "id": wf_id,
            "task_title": task_title.strip(),
            "conversation_id": (conversation_id or "").strip() or "default",
            "conversation_title": (conversation_title or "").strip(),
            "default_agent": agent,
            "client_name": (client_name or "").strip(),
            "client_version": (client_version or "").strip(),
            "status": "running",
            "summary": "",
            "created_at": now_str,
            "updated_at": now_str,
            "started_ts": now_ts,
            "finished_ts": None,
            "duration_sec": None,
            "steps": steps,
            "agents": {},
            "file_activities": [],
            "logs": [],
        }
        self._ensure_agent_unlocked(workflow, agent, ts=now_str)
        self._append_log(
            workflow,
            f"Initialized workflow '{workflow['task_title']}' with {len(steps)} steps.",
            level="info",
            agent_name=agent,
            ts=now_str,
        )

        with self._lock:
            if wf_id in self._workflows:
                del self._workflows[wf_id]
            # Keep newest workflows first by rebuilding insertion order.
            self._workflows = {wf_id: workflow, **self._workflows}
            self._active_workflow_id = wf_id
            while len(self._workflows) > self._max_workflows:
                oldest_id = next(reversed(self._workflows))
                if oldest_id == self._active_workflow_id and len(self._workflows) > 1:
                    break
                del self._workflows[oldest_id]

            return wf_id, self._summarize_workflow(workflow)

    def update_step(
        self,
        workflow_id: str | None,
        step_index: int,
        status: str,
        detail: str = "",
        agent_name: str = "",
        parent_agent: str = "",
        active_file: str = "",
        file_action: str = "",
    ) -> dict[str, Any]:
        """Update a step's status, timing metrics, agent hierarchy, and optional file activity."""
        if isinstance(step_index, bool) or not isinstance(step_index, int):
            raise ValueError("step_index must be an integer.")
        if not isinstance(status, str) or status not in VALID_STEP_STATUSES:
            raise ValueError(f"Invalid status '{status}'. Must be one of {VALID_STEP_STATUSES}.")
        if not isinstance(detail, str):
            raise ValueError("detail must be a string.")
        if not isinstance(agent_name, str) or not isinstance(parent_agent, str):
            raise ValueError("agent_name and parent_agent must be strings.")
        if not isinstance(active_file, str) or not isinstance(file_action, str):
            raise ValueError("active_file and file_action must be strings.")

        clean_file = (active_file or "").strip()
        resolved_action = (file_action or "").strip().lower() or "read"
        if clean_file and resolved_action not in VALID_FILE_ACTIONS:
            raise ValueError(
                f"Invalid file_action '{resolved_action}'. Must be one of {VALID_FILE_ACTIONS}."
            )

        now_str = _now_str()
        now_ts = time.time()

        with self._lock:
            workflow = self._resolve_workflow_unlocked(workflow_id)
            steps = workflow["steps"]
            if len(steps) >= self._max_steps_per_workflow:
                raise ValueError(
                    f"Workflow cannot exceed {self._max_steps_per_workflow} steps."
                )
            if step_index < 1 or step_index > len(steps):
                raise IndexError(f"step_index {step_index} is out of range (1..{len(steps)}).")

            step = steps[step_index - 1]
            prev_status = step["status"]
            prev_owner = step["agent"]
            target_agent = (
                self._resolve_agent_name_unlocked(workflow, agent_name)
                if agent_name
                else prev_owner
            )
            affected_agents: set[str] = {prev_owner}

            if status == "running":
                # Auto-complete earlier steps only for the same agent so concurrent
                # subagents never prematurely close Main Agent's coordinating step.
                for prev_step in steps[: step_index - 1]:
                    if prev_step["status"] in ("running", "pending") and prev_step["agent"] == target_agent:
                        _close_step(prev_step, "done", now_ts, now_str)
                        affected_agents.add(prev_step["agent"])

            step["status"] = status
            step["updated_at"] = now_str
            if detail:
                step["detail"] = detail
            elif prev_status == "pending" and status != "pending" and step.get("detail") == "Waiting...":
                step["detail"] = ""
            if agent_name:
                step["agent"] = target_agent
            if clean_file:
                step["active_file"] = clean_file
                step["file_action"] = resolved_action

            if status == "running":
                if step["started_ts"] is None or prev_status in _TERMINAL_STEP_STATUSES:
                    step["started_ts"] = now_ts
                    step["finished_ts"] = None
                    step["duration_sec"] = None
            elif status == "pending":
                step["started_ts"] = None
                step["finished_ts"] = None
                step["duration_sec"] = None
            elif status in _TERMINAL_STEP_STATUSES:
                _close_step(step, status, now_ts, now_str)

            workflow["updated_at"] = now_str
            if workflow["status"] in ("done", "error") and status == "running":
                workflow["status"] = "running"
                workflow["finished_ts"] = None
                workflow["duration_sec"] = None

            agent_rec = self._ensure_agent_unlocked(
                workflow,
                step["agent"],
                parent_agent=parent_agent,
                ts=now_str,
            )
            agent_rec["current_step_id"] = step["id"]
            agent_rec["current_step_title"] = step["title"]
            agent_rec["current_detail"] = step["detail"]
            agent_rec["updated_at"] = now_str

            affected_agents.add(agent_rec["name"])
            for ag_name in affected_agents:
                self._recompute_agent_status_unlocked(workflow, ag_name, now_str)

            if clean_file:
                self._append_file_activity_unlocked(
                    workflow,
                    agent_rec["name"],
                    resolved_action,
                    clean_file,
                    detail=detail or step["title"],
                    parent_agent=parent_agent,
                    ts=now_str,
                    step_id=step["id"],
                )

            msg_detail = detail or step["title"]
            self._append_log(
                workflow,
                f"Step {step_index} -> {status.upper()}: {msg_detail}",
                level=_status_to_log_level(status),
                agent_name=step["agent"],
                ts=now_str,
            )
            return copy.deepcopy(step)

    def add_step(
        self,
        workflow_id: str | None,
        title: str,
        agent_name: str = "",
        after_step: int | None = None,
        parent_agent: str = "",
    ) -> dict[str, Any]:
        """Insert a new pending step at the end or after a specific step index."""
        if not isinstance(title, str) or not title.strip():
            raise ValueError("title must be a non-empty string.")
        if after_step is not None and (isinstance(after_step, bool) or not isinstance(after_step, int)):
            raise ValueError("after_step must be an integer or None.")
        if not isinstance(agent_name, str) or not isinstance(parent_agent, str):
            raise ValueError("agent_name and parent_agent must be strings.")

        now_str = _now_str()
        with self._lock:
            workflow = self._resolve_workflow_unlocked(workflow_id)
            steps = workflow["steps"]
            if len(steps) >= self._max_steps_per_workflow:
                raise ValueError(
                    f"Workflow cannot exceed {self._max_steps_per_workflow} steps."
                )

            if after_step is None:
                insert_pos = len(steps)
            else:
                if after_step < 0 or after_step > len(steps):
                    raise IndexError(f"after_step {after_step} is out of range (0..{len(steps)}).")
                insert_pos = after_step

            agent = self._resolve_agent_name_unlocked(workflow, agent_name)
            self._ensure_agent_unlocked(
                workflow,
                agent,
                parent_agent=parent_agent,
                ts=now_str,
            )
            new_step = {
                "id": insert_pos + 1,
                "agent": agent,
                "title": title.strip(),
                "status": "pending",
                "detail": "Waiting...",
                "updated_at": now_str,
                "started_ts": None,
                "finished_ts": None,
                "duration_sec": None,
                "active_file": "",
                "file_action": "",
            }
            steps.insert(insert_pos, new_step)
            for idx, step in enumerate(steps):
                step["id"] = idx + 1

            inserted_id = new_step["id"]
            for act in workflow.get("file_activities", []):
                step_id = act.get("step_id")
                if step_id is not None and step_id >= inserted_id:
                    act["step_id"] = step_id + 1
            for agent_rec in workflow.get("agents", {}).values():
                cur_step_id = agent_rec.get("current_step_id")
                if cur_step_id is not None and cur_step_id >= inserted_id:
                    agent_rec["current_step_id"] = cur_step_id + 1

            workflow["updated_at"] = now_str
            self._append_log(
                workflow,
                f"Added step {new_step['id']}: {new_step['title']}",
                level="info",
                agent_name=agent,
                ts=now_str,
            )
            return copy.deepcopy(new_step)

    def log_event(
        self,
        workflow_id: str | None,
        message: str,
        level: str = "info",
        agent_name: str = "",
    ) -> dict[str, Any]:
        """Append a custom structured log event to a workflow."""
        if not isinstance(message, str) or not message.strip():
            raise ValueError("message must be a non-empty string.")
        if not isinstance(level, str) or level not in VALID_LOG_LEVELS:
            raise ValueError(f"Invalid level '{level}'. Must be one of {VALID_LOG_LEVELS}.")

        now_str = _now_str()
        with self._lock:
            workflow = self._resolve_workflow_unlocked(workflow_id)
            workflow["updated_at"] = now_str
            resolved_agent = self._resolve_agent_name_unlocked(workflow, agent_name)
            self._ensure_agent_unlocked(workflow, resolved_agent, ts=now_str)
            self._append_log(
                workflow,
                message.strip(),
                level=level,
                agent_name=resolved_agent,
                ts=now_str,
            )
            return copy.deepcopy(workflow["logs"][-1])

    def report_file_activity(
        self,
        workflow_id: str | None,
        agent_name: str,
        action: str,
        file_path: str,
        detail: str = "",
        parent_agent: str = "",
        step_index: int | None = None,
    ) -> dict[str, Any]:
        """Record a granular file read/edit/write/search/research/delete event for an agent."""
        if not isinstance(action, str):
            raise ValueError("action must be a string.")
        if not isinstance(file_path, str) or not file_path.strip():
            raise ValueError("file_path must be a non-empty string.")
        normalized_action = action.strip().lower()
        if normalized_action not in VALID_FILE_ACTIONS:
            raise ValueError(
                f"Invalid action '{normalized_action}'. Must be one of {VALID_FILE_ACTIONS}."
            )

        now_str = _now_str()
        with self._lock:
            workflow = self._resolve_workflow_unlocked(workflow_id)
            entry = self._append_file_activity_unlocked(
                workflow,
                agent_name,
                normalized_action,
                file_path,
                detail=detail,
                parent_agent=parent_agent,
                ts=now_str,
                step_id=step_index,
            )
            workflow["updated_at"] = now_str
            msg = f"[{normalized_action.upper()}] {entry['file_path']}"
            if entry["detail"]:
                msg = f"{msg} — {entry['detail']}"
            self._append_log(
                workflow,
                msg,
                level="info",
                agent_name=entry["agent"],
                ts=now_str,
            )
            return copy.deepcopy(entry)

    def set_agent_status(
        self,
        workflow_id: str | None,
        agent_name: str,
        status: str,
        parent_agent: str = "",
        detail: str = "",
    ) -> dict[str, Any]:
        """Register or update an agent node's status without creating a workflow step."""
        if not isinstance(agent_name, str) or not agent_name.strip():
            raise ValueError("agent_name must be a non-empty string.")
        if not isinstance(parent_agent, str) or not isinstance(detail, str):
            raise ValueError("parent_agent and detail must be strings.")
        if not isinstance(status, str):
            raise ValueError("status must be a string.")
        normalized_status = status.strip().lower()
        if normalized_status not in VALID_STEP_STATUSES:
            raise ValueError(
                f"Invalid status '{normalized_status}'. Must be one of {VALID_STEP_STATUSES}."
            )

        now_str = _now_str()
        clean_detail = detail.strip()
        with self._lock:
            workflow = self._resolve_workflow_unlocked(workflow_id)
            agent_rec = self._ensure_agent_unlocked(
                workflow,
                agent_name,
                parent_agent=parent_agent,
                ts=now_str,
            )
            agent_rec["status"] = normalized_status
            agent_rec["updated_at"] = now_str
            if clean_detail:
                agent_rec["current_detail"] = clean_detail
            workflow["updated_at"] = now_str

            msg = f"Agent {agent_rec['name']} -> {normalized_status.upper()}"
            if clean_detail:
                msg = f"{msg}: {clean_detail}"
            self._append_log(
                workflow,
                msg,
                level=_status_to_log_level(normalized_status),
                agent_name=agent_rec["name"],
                ts=now_str,
            )
            return copy.deepcopy(agent_rec)

    def finish_workflow(
        self,
        workflow_id: str | None,
        status: str = "done",
        summary: str = "",
    ) -> dict[str, Any]:
        """Finalize a workflow with 'done' or 'error' status and record total duration."""
        finish_statuses = tuple(st for st in VALID_WORKFLOW_STATUSES if st != "running")
        if status not in finish_statuses:
            raise ValueError(f"Workflow finish status must be one of {finish_statuses}.")

        now_str = _now_str()
        now_ts = time.time()

        with self._lock:
            workflow = self._resolve_workflow_unlocked(workflow_id)
            workflow["status"] = status
            workflow["summary"] = summary.strip() if summary else ""
            workflow["updated_at"] = now_str
            workflow["finished_ts"] = now_ts
            workflow["duration_sec"] = _compute_duration(workflow.get("started_ts"), now_ts)

            # Close dangling running steps (and unstarted pending steps on success) so none stay stuck.
            closeable_statuses = ("running", "pending") if status == "done" else ("running",)
            for step in workflow["steps"]:
                if step["status"] in closeable_statuses:
                    _close_step(step, status, now_ts, now_str)

            for agent_rec in workflow.get("agents", {}).values():
                if agent_rec.get("status") == "running" or (
                    status == "done" and agent_rec.get("status") == "pending"
                ):
                    agent_rec["status"] = status
                    agent_rec["updated_at"] = now_str

            msg = f"Workflow finished with status {status.upper()}"
            if workflow["summary"]:
                msg = f"{msg}: {workflow['summary']}"
            self._append_log(
                workflow,
                msg,
                level=_status_to_log_level(status),
                agent_name=workflow.get("default_agent", DEFAULT_AGENT_NAME),
                ts=now_str,
            )
            return self._summarize_workflow(workflow)

    def get_workflow_state(
        self,
        workflow_id: str | None = None,
        max_logs: int | None = None,
        max_activities: int | None = None,
        strip_internal_ts: bool = False,
    ) -> dict[str, Any] | None:
        """Return a deep copy of the requested or active workflow, or None if empty."""
        with self._lock:
            target_id = workflow_id or self._active_workflow_id
            if not target_id or target_id not in self._workflows:
                return None
            source_wf = self._workflows[target_id]
            sliced_wf = dict(source_wf)
            if max_logs is not None:
                limit = max(0, int(max_logs))
                sliced_wf["logs"] = source_wf["logs"][-limit:] if limit > 0 else []
            if max_activities is not None:
                limit = max(0, int(max_activities))
                sliced_wf["file_activities"] = source_wf["file_activities"][-limit:] if limit > 0 else []
            summary = self._summarize_workflow(sliced_wf)
            if strip_internal_ts:
                summary.pop("started_ts", None)
                summary.pop("finished_ts", None)
                for step in summary.get("steps", []):
                    step.pop("started_ts", None)
                    step.pop("finished_ts", None)
            return summary

    def get_snapshot(self) -> dict[str, Any]:
        """Return the full multi-workflow snapshot for SSE broadcasts and /api/state."""
        with self._lock:
            return {
                "active_workflow_id": self._active_workflow_id,
                "workflows": [self._summarize_workflow(wf) for wf in self._workflows.values()],
            }

    def get_snapshot_json(self) -> str:
        """Serialize the multi-workflow snapshot directly under lock without deepcopy."""
        with self._lock:
            payload = {
                "active_workflow_id": self._active_workflow_id,
                "workflows": [
                    self._summarize_workflow(wf, deepcopy_data=False)
                    for wf in self._workflows.values()
                ],
            }
            return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))

    def get_workflow_delta_json(self, workflow_id: str | None = None) -> str:
        """Serialize a single-workflow delta payload directly under lock without deepcopy."""
        with self._lock:
            target_id = workflow_id or self._active_workflow_id
            if not target_id or target_id not in self._workflows:
                payload = {
                    "active_workflow_id": self._active_workflow_id,
                    "workflows": [
                        self._summarize_workflow(wf, deepcopy_data=False)
                        for wf in self._workflows.values()
                    ],
                }
                return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
            payload = {
                "type": "workflow_delta",
                "active_workflow_id": self._active_workflow_id,
                "workflow_ids": list(self._workflows.keys()),
                "workflow": self._summarize_workflow(self._workflows[target_id], deepcopy_data=False),
            }
            return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
