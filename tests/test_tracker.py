"""Unit and integration tests for WorkflowStore and TrackerRuntime."""

from __future__ import annotations

import http.client
import io
import json
import os
import queue
import re
import shutil
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from agent_tracker_mcp.installer import (
    AGENT_TRACKER_RULES_BLOCK,
    RULES_END_MARKER,
    RULES_START_MARKER,
    _claude_desktop_config_path,
    _prompt_targets,
    build_server_entry,
    detect_mcp_clients,
    install_gemini_rules,
    install_to_config,
    install_ui_launcher,
    main as installer_main,
)
from agent_tracker_mcp.server import (
    MAX_POST_BODY_BYTES,
    MAX_SSE_CLIENTS,
    UPDATE_CHECK_ERROR_TTL_SECONDS,
    UPDATE_CHECK_TTL_SECONDS,
    UPDATE_REFRESH_COOLDOWN_SECONDS,
    TrackerRuntime,
    _ReusableThreadingHTTPServer,
    get_config_from_env,
    get_dashboard_url,
)
from agent_tracker_mcp.state import WorkflowStore


class WorkflowStoreTests(unittest.TestCase):
    """Tests for in-memory WorkflowStore behavior."""

    def test_init_update_timer_and_skipped(self) -> None:
        store = WorkflowStore()
        wf_id, wf = store.init_workflow("Build feature", ["Design", "Code", "Test"], "Architect")
        self.assertEqual(wf["status"], "running")
        self.assertEqual(wf["total_steps"], 3)
        self.assertEqual(wf["completed_steps"], 0)

        step1_running = store.update_step(wf_id, 1, "running", "Drafting spec")
        self.assertEqual(step1_running["status"], "running")
        self.assertIsNotNone(step1_running["started_ts"])
        self.assertIsNone(step1_running["duration_sec"])

        time.sleep(0.02)
        step1_done = store.update_step(wf_id, 1, "done", "Spec ready", agent_name="Designer")
        self.assertEqual(step1_done["status"], "done")
        self.assertEqual(step1_done["agent"], "Designer")
        self.assertIsNotNone(step1_done["finished_ts"])
        self.assertGreaterEqual(step1_done["duration_sec"], 0.01)

        step2_skip = store.update_step(wf_id, 2, "skipped", "Already implemented")
        self.assertEqual(step2_skip["status"], "skipped")
        self.assertIsNotNone(step2_skip["duration_sec"])

        current = store.get_workflow_state(wf_id)
        self.assertIsNotNone(current)
        self.assertEqual(current["completed_steps"], 2)

    def test_add_step_and_renumbering(self) -> None:
        store = WorkflowStore()
        wf_id, _ = store.init_workflow("Refactor", ["Step A", "Step C"])

        inserted = store.add_step(wf_id, "Step B", agent_name="Coder", after_step=1)
        self.assertEqual(inserted["id"], 2)

        appended = store.add_step(wf_id, "Step D")
        self.assertEqual(appended["id"], 4)

        state = store.get_workflow_state(wf_id)
        self.assertEqual([s["title"] for s in state["steps"]], ["Step A", "Step B", "Step C", "Step D"])
        self.assertEqual([s["id"] for s in state["steps"]], [1, 2, 3, 4])

    def test_add_step_shifts_activity_and_agent_step_ids(self) -> None:
        store = WorkflowStore()
        wf_id, _ = store.init_workflow("Insert Middle", ["Plan", "Implement"], "Main Agent")
        store.update_step(wf_id, 1, "done", "Planned")
        store.update_step(wf_id, 2, "running", "Coding", agent_name="Coder", parent_agent="Main Agent")
        store.report_file_activity(wf_id, "Main Agent", "read", "README.md", step_index=1)
        store.report_file_activity(wf_id, "Coder", "edit", "app.py", step_index=2)

        inserted = store.add_step(wf_id, "Review Spec", agent_name="Reviewer", after_step=1)
        self.assertEqual(inserted["id"], 2)

        state = store.get_workflow_state(wf_id)
        self.assertIsNotNone(state)
        self.assertEqual([s["title"] for s in state["steps"]], ["Plan", "Review Spec", "Implement"])
        self.assertEqual([act["step_id"] for act in state["file_activities"]], [1, 3])
        self.assertEqual(state["agents"]["Coder"]["current_step_id"], 3)
        self.assertEqual(state["agents"]["Main Agent"]["current_step_id"], 1)

    def test_log_event_and_finish_workflow(self) -> None:
        store = WorkflowStore()
        wf_id, _ = store.init_workflow("Deploy", ["Build", "Release"])
        store.update_step(wf_id, 1, "done", "Compiled")
        store.update_step(wf_id, 2, "running", "Uploading")

        log = store.log_event(wf_id, "Checksum verified", level="success", agent_name="CI")
        self.assertEqual(log["level"], "success")
        self.assertEqual(log["agent"], "CI")

        finished = store.finish_workflow(wf_id, status="done", summary="All green")
        self.assertEqual(finished["status"], "done")
        self.assertEqual(finished["summary"], "All green")
        self.assertIsNotNone(finished["duration_sec"])
        # Dangling running step 2 must be closed automatically.
        self.assertEqual(finished["steps"][1]["status"], "done")
        self.assertIsNotNone(finished["steps"][1]["duration_sec"])

    def test_multi_workflow_and_caps(self) -> None:
        store = WorkflowStore(max_workflows=2, max_logs_per_workflow=3)
        wf1, _ = store.init_workflow("WF 1", ["A"])
        wf2, _ = store.init_workflow("WF 2", ["B"])
        wf3, _ = store.init_workflow("WF 3", ["C"])

        snapshot = store.get_snapshot()
        ids = [wf["id"] for wf in snapshot["workflows"]]
        self.assertEqual(ids, [wf3, wf2])
        self.assertNotIn(wf1, ids)

        for i in range(5):
            store.log_event(wf3, f"msg {i}")
        wf3_state = store.get_workflow_state(wf3)
        self.assertEqual(len(wf3_state["logs"]), 3)
        self.assertEqual([entry["message"] for entry in wf3_state["logs"]], ["msg 2", "msg 3", "msg 4"])

    def test_agent_hierarchy_and_report_file_activity(self) -> None:
        store = WorkflowStore(max_file_activities_per_workflow=3)
        wf_id, _ = store.init_workflow("Refactor UI", ["Scan", "Edit UI"], "Main Agent")

        store.update_step(
            wf_id,
            1,
            "running",
            "Scanning state",
            agent_name="Researcher",
            parent_agent="Main Agent",
            active_file="tracker/state.py",
            file_action="read",
        )
        store.report_file_activity(
            wf_id,
            agent_name="Researcher",
            action="search",
            file_path="tracker/server.py",
            detail="Finding routes",
            parent_agent="Main Agent",
        )
        store.report_file_activity(
            wf_id,
            agent_name="UI Refactorer",
            action="edit",
            file_path="tracker/static/dashboard.html",
            detail="Updating Bezier curves",
            parent_agent="Main Agent",
        )
        store.report_file_activity(
            wf_id,
            agent_name="UI Refactorer",
            action="write",
            file_path="tests/test_tracker.py",
            detail="Adding tests",
            parent_agent="MainAgent",
        )

        with self.assertRaises(ValueError):
            store.report_file_activity(wf_id, "Researcher", "invalid_action", "a.py")
        with self.assertRaises(ValueError):
            store.report_file_activity(wf_id, "Researcher", "read", "   ")

        state = store.get_workflow_state(wf_id)
        self.assertIsNotNone(state)
        self.assertIn("Researcher", state["agents"])
        self.assertEqual(state["agents"]["Researcher"]["parent"], "Main Agent")
        # Legacy 'MainAgent' parent alias maps cleanly onto 'Main Agent' root.
        self.assertEqual(state["agents"]["UI Refactorer"]["parent"], "Main Agent")
        self.assertNotIn("MainAgent", state["agents"])
        self.assertEqual(state["steps"][0]["active_file"], "tracker/state.py")
        self.assertEqual(state["steps"][0]["file_action"], "read")
        self.assertEqual(state["agents"]["Researcher"]["active_file"], "tracker/server.py")
        self.assertEqual(state["agents"]["Researcher"]["active_action"], "search")
        self.assertEqual(state["agents"]["UI Refactorer"]["active_file"], "tests/test_tracker.py")
        # Cap of 3 file_activities enforced.
        self.assertEqual(len(state["file_activities"]), 3)
        self.assertEqual(state["file_activities"][0]["file_path"], "tracker/server.py")

    def test_dashboard_contains_step_node_graph_support(self) -> None:
        dashboard_path = (
            Path(__file__).resolve().parent.parent
            / "src"
            / "agent_tracker_mcp"
            / "static"
            / "dashboard.html"
        )
        html = dashboard_path.read_text(encoding="utf-8")
        self.assertIn("node-step-card", html)
        self.assertIn("stepNodes", html)
        self.assertIn("selectNodeById", html)
        self.assertIn("conv-group", html)
        self.assertIn("convOpenState", html)
        self.assertIn("node-action-card", html)
        self.assertIn("stepExpandState", html)
        self.assertIn("act-research", html)
        self.assertIn("step-toggle-btn", html)
        self.assertIn("computeGraphSignature", html)
        self.assertIn("data-live-step-dur", html)
        self.assertIn("sidebar-toggle-btn", html)
        self.assertIn("insp-toggle-btn", html)
        self.assertIn("sidebar-closed", html)
        self.assertIn("agentTracker.leftPanelOpen", html)
        self.assertIn("agentTracker.rightPanelOpen", html)
        self.assertIn("toggleLeftPanel", html)
        self.assertIn("toggleRightPanel", html)
        self.assertIn("(max-width: 899px)", html)
        self.assertIn("wf-count-pill", html)
        self.assertIn("filesSectionHtml", html)
        self.assertIn("logsSectionHtml", html)
        self.assertIn("has-branch-port", html)
        self.assertIn("port-num-val", html)
        self.assertIn("port-plus", html)
        self.assertIn("port-minus", html)
        self.assertIn("client_antigravity", html)
        self.assertIn("client_claude", html)
        self.assertIn("matchClientMeta", html)
        self.assertIn("Main Agent", html)
        self.assertIn("node-agent-pod", html)
        self.assertIn("node-subagent-card", html)
        self.assertIn("pod-header", html)
        self.assertIn("pod-body", html)
        self.assertIn("wing-left", html)
        self.assertIn("wing-right", html)
        self.assertIn("hub-glow", html)
        self.assertIn("edge-halo", html)
        self.assertIn("step-num-box", html)
        self.assertIn("data-live-card-dur", html)
        self.assertIn("Math.floor(Math.max(0, sec))", html)
        self.assertIn("borderTraceSpin", html)
        self.assertIn("conic-gradient", html)
        self.assertIn("animateCameraTo", html)
        self.assertIn("stepSpringScalar", html)
        self.assertIn("stepUnifiedMotion", html)
        self.assertIn("evalCubicBezier", html)
        self.assertIn("step-file-slot", html)
        self.assertIn("stageCrossFade", html)
        self.assertIn("inspBodyFade", html)
        self.assertIn("node-exiting", html)
        self.assertIn("CAM_WHEEL_ZOOM_OMEGA", html)
        self.assertIn("panCameraBy", html)
        self.assertIn("focusSelectedNode", html)
        self.assertIn("recentSelectionFocus", html)
        self.assertIn("syncRunningEdgeDots", html)
        self.assertIn("pan-gpu", html)
        self.assertIn("topbar-progress-fill.running", html)
        self.assertIn("topbar-progress-fill.done", html)
        self.assertIn("topbar-progress-fill.error", html)
        self.assertIn("topbarShimmer", html)
        self.assertIn("::-webkit-scrollbar-thumb", html)
        self.assertIn("setupAppleScrollContainers", html)
        self.assertIn("can-scroll-down", html)
        self.assertIn("clearCardSelection", html)
        self.assertIn("selectionClearedByUser", html)
        self.assertIn("setRightPanelOpen(false, { recenter: false })", html)
        self.assertIn("isWorkflowAllStepsDone", html)
        self.assertIn("focusWorkflowOverview", html)
        self.assertIn("syncFollowCamera", html)
        self.assertIn("Hoạt động (${a.files.length})", html)
        self.assertIn("step-row clickable status-", html)
        self.assertIn("insp-head-actions", html)
        self.assertIn("fitCameraToBounds", html)
        self.assertIn("data-select-node", html)
        self.assertIn("computeInspectorFeedSignature", html)
        self.assertIn("syncNodeLogsFromWorkflow", html)
        self.assertIn("step-trace-ring", html)
        self.assertIn("edgeParticleMove", html)
        self.assertIn("computeSidebarSignature", html)
        self.assertIn("applySnapshotPayload", html)
        self.assertNotIn("--label-1", html)
        self.assertNotIn("stopEdgeSync", html)
        self.assertNotIn("File đang đọc / sửa", html)
        self.assertNotIn("wf-status-pill", html)
        self.assertNotIn("tag-pill", html)
        self.assertNotIn("wf-count-pill.running", html)
        self.assertNotIn("wf-count-pill.done", html)
        self.assertNotIn("wf-dot", html)
        self.assertNotIn("step-dot", html)
        self.assertNotIn("statusColor", html)
        self.assertNotIn("step-toggle-chevron", html)
        self.assertNotIn("status-dot", html)
        self.assertNotIn("step-handle-count", html)
        self.assertNotIn("Chưa truy cập file", html)
        self.assertNotIn("Đang chờ thực hiện...", html)

    def test_conversation_grouping_metadata_and_runtime_fallback(self) -> None:
        store = WorkflowStore()
        _, wf_explicit = store.init_workflow(
            "Task A",
            ["Step 1"],
            conversation_id="conv-123",
            conversation_title="Fix Auth",
        )
        self.assertEqual(wf_explicit["conversation_id"], "conv-123")
        self.assertEqual(wf_explicit["conversation_title"], "Fix Auth")

        _, wf_default = store.init_workflow("Task B", ["Step 1"])
        self.assertEqual(wf_default["conversation_id"], "default")
        self.assertEqual(wf_default["conversation_title"], "")

        hub = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=1.0)
        try:
            self.assertTrue(hub.start())
            res = hub.call("init_workflow", {"task_title": "Task C", "step_titles": ["S1"]})
            self.assertEqual(res["workflow"]["conversation_id"], hub.session_id)
        finally:
            hub.shutdown()

    def test_auto_complete_prior_running_step_and_compact_state(self) -> None:
        store = WorkflowStore()
        wf_id, _ = store.init_workflow("Auto Advance", ["Step 1", "Step 2", "Step 3", "Step 4"], "Main Agent")

        store.update_step(wf_id, 1, "running", "Root planning")
        store.update_step(wf_id, 2, "running", "Working on 2", agent_name="WorkerA")
        act_auto = store.report_file_activity(wf_id, "WorkerA", "research", "OAuth2 PKCE", "Checking spec")
        self.assertEqual(act_auto["step_id"], 2)
        act_explicit = store.report_file_activity(wf_id, "WorkerA", "read", "spec.md", step_index=4)
        self.assertEqual(act_explicit["step_id"], 4)
        time.sleep(0.01)
        # Advancing to step 3 with WorkerB must leave Main Agent's coordinating step 1
        # and WorkerA's concurrent step 2 running in parallel.
        store.update_step(wf_id, 3, "running", "Working on 3", agent_name="WorkerB")
        # Advancing WorkerB to step 4 must auto-complete WorkerB's own prior step 3.
        store.update_step(wf_id, 4, "running", "Working on 4", agent_name="WorkerB")

        state = store.get_workflow_state(wf_id)
        self.assertIsNotNone(state)
        self.assertEqual(state["steps"][0]["status"], "running")
        self.assertIsNone(state["steps"][0]["duration_sec"])
        self.assertEqual(state["steps"][1]["status"], "running")
        self.assertEqual(state["steps"][2]["status"], "done")
        self.assertEqual(state["steps"][3]["status"], "running")
        self.assertEqual(state["agents"]["WorkerA"]["status"], "running")
        self.assertEqual(state["agents"]["WorkerB"]["status"], "running")

        for i in range(8):
            store.log_event(wf_id, f"log {i}")
            store.report_file_activity(wf_id, "WorkerB", "read", f"file_{i}.py")

        compact = store.get_workflow_state(wf_id, max_logs=3, max_activities=2)
        self.assertIsNotNone(compact)
        self.assertEqual(len(compact["logs"]), 3)
        self.assertEqual(
            [item["message"] for item in compact["logs"]],
            ["[READ] file_6.py", "log 7", "[READ] file_7.py"],
        )
        self.assertEqual(len(compact["file_activities"]), 2)
        self.assertEqual(
            [item["file_path"] for item in compact["file_activities"]],
            ["file_6.py", "file_7.py"],
        )

    def test_auto_complete_prior_pending_and_finish_pending_steps(self) -> None:
        store = WorkflowStore()
        wf_id, _ = store.init_workflow("Skip Step 1", ["S1", "S2", "S3", "S4"])
        store.update_step(wf_id, 2, "skipped", "Not needed")
        store.update_step(wf_id, 3, "running", "Executing 3")

        mid = store.get_workflow_state(wf_id)
        self.assertIsNotNone(mid)
        self.assertEqual(mid["steps"][0]["status"], "done")
        self.assertEqual(mid["steps"][0]["detail"], "")
        self.assertIsNotNone(mid["steps"][0]["duration_sec"])
        self.assertEqual(mid["steps"][1]["status"], "skipped")
        self.assertEqual(mid["steps"][2]["status"], "running")
        self.assertEqual(mid["steps"][3]["status"], "pending")

        done_wf = store.finish_workflow(wf_id, status="done")
        self.assertEqual([s["status"] for s in done_wf["steps"]], ["done", "skipped", "done", "done"])

        wf_err, _ = store.init_workflow("Error Flow", ["E1", "E2", "E3"])
        store.update_step(wf_err, 2, "running", "Working on 2")
        err_wf = store.finish_workflow(wf_err, status="error")
        self.assertEqual([s["status"] for s in err_wf["steps"]], ["done", "error", "pending"])

    def test_be04_be05_waiting_cleared_and_agent_status_recomputed(self) -> None:
        store = WorkflowStore()
        wf_id, _ = store.init_workflow("Reassign & Status", ["S1", "S2", "S3"], "Main Agent")

        # BE-04: pending -> running without detail clears "Waiting..." on step and agent.
        step1 = store.update_step(wf_id, 1, "running")
        self.assertEqual(step1["detail"], "")
        mid = store.get_workflow_state(wf_id)
        assert mid is not None
        self.assertEqual(mid["agents"]["Main Agent"]["current_detail"], "")

        # BE-05 part 1: Reassigning running step to another agent recomputes old agent status.
        store.update_step(wf_id, 2, "running", "A works", agent_name="AgentA")
        store.update_step(wf_id, 2, "running", "B takes over", agent_name="AgentB")
        after_reassign = store.get_workflow_state(wf_id)
        assert after_reassign is not None
        self.assertEqual(after_reassign["agents"]["AgentA"]["status"], "pending")
        self.assertEqual(after_reassign["agents"]["AgentB"]["status"], "running")

        # BE-05 part 2: Starting a subagent step leaves Main Agent's running step open;
        # closing Main Agent's running step preserves error status from step 1.
        store.update_step(wf_id, 1, "error", "Root failed", agent_name="Main Agent")
        store.update_step(wf_id, 2, "running", "Root step 2", agent_name="Main Agent")
        store.update_step(wf_id, 3, "running", "SubC runs", agent_name="SubC")
        after_sub = store.get_workflow_state(wf_id)
        assert after_sub is not None
        self.assertEqual(after_sub["steps"][1]["status"], "running")
        self.assertEqual(after_sub["agents"]["Main Agent"]["status"], "running")
        self.assertEqual(after_sub["agents"]["SubC"]["status"], "running")

        store.update_step(wf_id, 2, "done", "Root step 2 finished", agent_name="Main Agent")
        after_root_done = store.get_workflow_state(wf_id)
        assert after_root_done is not None
        self.assertEqual(after_root_done["steps"][1]["status"], "done")
        self.assertEqual(after_root_done["agents"]["Main Agent"]["status"], "error")

    def test_mcp_tool_compact_responses(self) -> None:
        import agent_tracker_mcp as mcp_mod

        prev_runtime = mcp_mod.runtime
        prev_started = mcp_mod._runtime_started
        prev_wf_id = mcp_mod._current_workflow_id
        prev_announced = mcp_mod._url_announced
        test_rt = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=1.0)
        try:
            self.assertTrue(test_rt.start())
            mcp_mod.runtime = test_rt
            mcp_mod._runtime_started = True
            mcp_mod._current_workflow_id = None
            mcp_mod._url_announced = False

            class _ClientInfo:
                def __init__(self, name: str, version: str) -> None:
                    self.name = name
                    self.version = version

            class _ClientParams:
                def __init__(self, name: str, version: str) -> None:
                    self.client_info = _ClientInfo(name, version)

            class _Session:
                def __init__(self, name: str, version: str) -> None:
                    self.client_params = _ClientParams(name, version)

            class _Ctx:
                def __init__(self, name: str, version: str) -> None:
                    self.session = _Session(name, version)

            init_out = mcp_mod.init_workflow("Compact WF", ["S1", "S2"], ctx=_Ctx("claude-code", "2.1.0"))
            self.assertTrue(init_out.startswith("ok wf-"))
            self.assertIn("http://", init_out)
            first_wf_id = init_out.split()[1]

            self.assertEqual(mcp_mod.update_step(1, "running", d="Working", ag="Main Agent", f="a.py", a="read"), "ok")
            self.assertTrue(mcp_mod.update_step(1, "running", a="invalid_action").startswith("err:"))
            self.assertEqual(
                mcp_mod.report_file_activity("Main Agent", "edit", "a.py", d="Updated"),
                "ok",
            )
            self.assertEqual(mcp_mod.add_step("S3"), "ok #3")
            self.assertEqual(mcp_mod.log_event("note"), "ok")

            state_out = mcp_mod.get_workflow_state()
            self.assertNotIn("\n", state_out)
            self.assertIn('"task_title":"Compact WF"', state_out)
            self.assertIn('"default_agent":"Main Agent"', state_out)
            self.assertIn('"client_name":"claude-code"', state_out)
            self.assertIn('"client_version":"2.1.0"', state_out)
            self.assertNotIn('"started_ts"', state_out)
            self.assertNotIn('"finished_ts"', state_out)
            self.assertTrue(mcp_mod.finish_workflow("done", "all set").startswith("ok done "))

            # Generic VS Code handshake under Antigravity host resolves to 'antigravity'.
            with mock.patch.dict(os.environ, {"ANTIGRAVITY_AGENT": "1", "ANTIGRAVITY_LS_VERSION": "1.99"}):
                ag_name, ag_ver = mcp_mod._extract_client_metadata(_Ctx("vscode", ""))
            self.assertEqual(ag_name, "antigravity")
            self.assertEqual(ag_ver, "1.99")

            # BE-07: Generic VS Code handshake detects forked IDE env markers too.
            for env_vars, expected_client in [
                ({"CURSOR_TRACE_ID": "abc"}, "cursor"),
                ({"WINDSURF_IPC_HOOK": "/tmp/ws"}, "windsurf"),
                ({"CLAUDECODE": "1"}, "claude-code"),
                ({"GEMINI_CLI": "1"}, "gemini-cli"),
                ({"CODEX_THREAD_ID": "t1"}, "codex"),
            ]:
                with mock.patch.dict(os.environ, env_vars, clear=True):
                    fork_name, _ = mcp_mod._extract_client_metadata(_Ctx("vscode", "1.0"))
                self.assertEqual(fork_name, expected_client)

            # Unknown client with clean env leaves client_name empty.
            with mock.patch.dict(os.environ, {}, clear=True):
                empty_name, empty_ver = mcp_mod._extract_client_metadata(None)
            self.assertEqual((empty_name, empty_ver), ("", ""))

            # Second workflow omits URL announcement and supports explicit wf on get/finish.
            second_init_out = mcp_mod.init_workflow("Second WF", ["S1"])
            self.assertTrue(second_init_out.startswith("ok wf-"))
            self.assertNotIn("http://", second_init_out)
            self.assertIn('"task_title":"Compact WF"', mcp_mod.get_workflow_state(wf=first_wf_id))
            self.assertTrue(mcp_mod.finish_workflow("done", "done 2").startswith("ok done "))

            # Runtime must still accept legacy long keys for backward compatibility.
            legacy_wf = test_rt.call(
                "init_workflow",
                {"task_title": "Legacy WF", "step_titles": ["L1"], "default_agent": "MainAgent"},
            )["workflow_id"]
            test_rt.call(
                "update_step",
                {
                    "workflow_id": legacy_wf,
                    "step_index": 1,
                    "status": "done",
                    "detail": "legacy ok",
                    "agent_name": "MainAgent",
                },
            )
            legacy_state = test_rt.call("get_workflow_state", {"workflow_id": legacy_wf})
            self.assertEqual(legacy_state["steps"][0]["status"], "done")

            # Broadcast must skip snapshot serialization when no SSE clients are connected.
            called = False
            orig_snapshot_json = test_rt.store.get_snapshot_json

            def spy_snapshot_json() -> str:
                nonlocal called
                called = True
                return orig_snapshot_json()

            test_rt.store.get_snapshot_json = spy_snapshot_json  # type: ignore[method-assign]
            test_rt.broadcast_state()
            self.assertFalse(called)
        finally:
            mcp_mod.runtime = prev_runtime
            mcp_mod._runtime_started = prev_started
            mcp_mod._current_workflow_id = prev_wf_id
            mcp_mod._url_announced = prev_announced
            test_rt.shutdown()


class TrackerRuntimeTests(unittest.TestCase):
    """Tests for Hub/Client HTTP+SSE runtime and failover."""

    def test_hub_client_http_and_sse(self) -> None:
        hub = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=1.0)
        client = None
        try:
            self.assertTrue(hub.start())
            self.assertTrue(hub.is_hub)

            client = TrackerRuntime(host="127.0.0.1", port=hub.port, sse_heartbeat=1.0)
            self.assertFalse(client.start())
            self.assertFalse(client.is_hub)

            init_res = client.call(
                "init_workflow",
                {"task_title": "Client Task", "step_titles": ["One", "Two"], "default_agent": "Bot"},
            )
            wf_id = init_res["workflow_id"]
            client.call(
                "update_step",
                {"workflow_id": wf_id, "step_index": 1, "status": "done", "detail": "Done via RPC"},
            )
            client.call(
                "add_step",
                {"workflow_id": wf_id, "title": "Three", "agent_name": "QA"},
            )
            client.call(
                "log_event",
                {"workflow_id": wf_id, "message": "Checkpoint", "level": "info"},
            )

            # Verify /api/state reflects Client RPC calls on Hub.
            with urllib.request.urlopen(f"{hub.dashboard_url}/api/state", timeout=3.0) as resp:
                self.assertEqual(resp.status, 200)
                snapshot = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(snapshot["active_workflow_id"], wf_id)
            self.assertEqual(len(snapshot["workflows"][0]["steps"]), 3)

            # Verify / serves HTML dashboard.
            with urllib.request.urlopen(f"{hub.dashboard_url}/", timeout=3.0) as resp:
                self.assertEqual(resp.status, 200)
                html = resp.read().decode("utf-8")
            self.assertIn("Antigravity Agent Tracker", html)

            # Verify /events streams SSE data frame immediately on connect.
            with urllib.request.urlopen(f"{hub.dashboard_url}/events", timeout=3.0) as resp:
                self.assertEqual(resp.status, 200)
                self.assertIn("text/event-stream", resp.headers.get("Content-Type", ""))
                first_line = resp.readline().decode("utf-8")
                self.assertTrue(first_line.startswith("data: "))
                sse_payload = json.loads(first_line[len("data: ") :])
                self.assertEqual(sse_payload["active_workflow_id"], wf_id)
        finally:
            if client is not None:
                client.shutdown()
            hub.shutdown()

    def test_client_failover_promotes_to_hub(self) -> None:
        hub = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=1.0)
        client = None
        try:
            self.assertTrue(hub.start())
            port = hub.port
            client = TrackerRuntime(host="127.0.0.1", port=port, sse_heartbeat=1.0)
            self.assertFalse(client.start())

            # Stop the initial Hub; next RPC from Client should trigger failover promotion.
            hub.shutdown()

            res = client.call(
                "init_workflow",
                {"task_title": "Failover Task", "step_titles": ["Recover"]},
            )
            self.assertTrue(client.is_hub)
            self.assertEqual(res["workflow"]["task_title"], "Failover Task")

            with urllib.request.urlopen(f"{client.dashboard_url}/api/state", timeout=3.0) as resp:
                snapshot = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(snapshot["workflows"][0]["task_title"], "Failover Task")
        finally:
            if client is not None:
                client.shutdown()
            hub.shutdown()

    def test_post_api_activity_endpoint(self) -> None:
        hub = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=1.0)
        try:
            self.assertTrue(hub.start())
            init_res = hub.call(
                "init_workflow",
                {"task_title": "Hook Activity", "step_titles": ["Work"], "default_agent": "MainAgent"},
            )
            wf_id = init_res["workflow_id"]

            payload = json.dumps(
                {
                    "workflow_id": wf_id,
                    "agent_name": "Codebase Researcher",
                    "parent_agent": "MainAgent",
                    "action": "read",
                    "file_path": "tracker/state.py",
                    "detail": "Reading WorkflowStore",
                }
            ).encode("utf-8")
            req = urllib.request.Request(
                f"{hub.dashboard_url}/api/activity",
                data=payload,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=3.0) as resp:
                self.assertEqual(resp.status, 200)
                body = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(body["ok"])
            self.assertEqual(body["result"]["action"], "read")

            with urllib.request.urlopen(f"{hub.dashboard_url}/api/state", timeout=3.0) as resp:
                snapshot = json.loads(resp.read().decode("utf-8"))
            wf = snapshot["workflows"][0]
            self.assertIn("Codebase Researcher", wf["agents"])
            self.assertEqual(wf["agents"]["Codebase Researcher"]["active_file"], "tracker/state.py")
            self.assertEqual(len(wf["file_activities"]), 1)
        finally:
            hub.shutdown()

    def test_startup_update_check_and_endpoint(self) -> None:
        hub = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=1.0)
        hub._get_local_commit_sha = lambda: "1111111aaaaaaa"  # type: ignore[method-assign]
        hub._fetch_remote_commit_sha = lambda url="", timeout=3.0: "2222222bbbbbbb"  # type: ignore[method-assign]
        try:
            self.assertTrue(hub.start())
            res = hub.check_for_updates()
            self.assertTrue(res["checked"])
            self.assertTrue(res["update_available"])
            self.assertEqual(res["local_sha"], "1111111")
            self.assertEqual(res["remote_sha"], "2222222")

            with urllib.request.urlopen(f"{hub._internal_url}/api/update-status", timeout=3.0) as resp:
                self.assertEqual(resp.status, 200)
                data = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(data["update_available"])
            self.assertEqual(data["update_cmd"], "uv cache clean --force agent-tracker-mcp")

            hub._fetch_remote_commit_sha = lambda url="", timeout=3.0: "1111111aaaaaaa"  # type: ignore[method-assign]
            res_same = hub.check_for_updates()
            self.assertFalse(res_same["update_available"])
        finally:
            hub.shutdown()

    def test_post_content_length_bounds_and_fast_sse_shutdown(self) -> None:
        hub = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=10.0)
        try:
            self.assertTrue(hub.start())

            req_neg = urllib.request.Request(
                f"{hub._internal_url}/api/rpc",
                data=b"",
                headers={"Content-Type": "application/json", "Content-Length": "-5"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as neg_ctx:
                urllib.request.urlopen(req_neg, timeout=3.0)
            self.assertEqual(neg_ctx.exception.code, 400)
            neg_ctx.exception.close()

            req_huge = urllib.request.Request(
                f"{hub._internal_url}/api/rpc",
                data=b"{}",
                headers={
                    "Content-Type": "application/json",
                    "Content-Length": str(MAX_POST_BODY_BYTES + 1),
                },
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as huge_ctx:
                urllib.request.urlopen(req_huge, timeout=3.0)
            self.assertEqual(huge_ctx.exception.code, 413)
            huge_ctx.exception.close()

            with urllib.request.urlopen(f"{hub._internal_url}/events", timeout=3.0) as resp:
                first_line = resp.readline().decode("utf-8")
                self.assertTrue(first_line.startswith("data: "))
                # Trigger a mutation and verify SSE emits a compact workflow_delta frame.
                wf_id = hub.call("init_workflow", {"t": "Delta WF", "st": ["S1"]})["workflow_id"]
                delta_line = ""
                for _ in range(4):
                    line = resp.readline().decode("utf-8")
                    if line.startswith("data: "):
                        delta_line = line
                        break
                self.assertTrue(delta_line.startswith("data: "))
                delta_payload = json.loads(delta_line[len("data: ") :])
                self.assertEqual(delta_payload["type"], "workflow_delta")
                self.assertEqual(delta_payload["workflow"]["id"], wf_id)
                self.assertIn(wf_id, delta_payload["workflow_ids"])
                t0 = time.monotonic()
                hub.shutdown()
                elapsed = time.monotonic() - t0
                self.assertLess(elapsed, 1.5)
        finally:
            hub.shutdown()

    def test_post_rejects_csrf_origin_host_and_non_json_content_type(self) -> None:
        hub = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=1.0)
        try:
            self.assertTrue(hub.start())
            payload = json.dumps({"action": "get_snapshot", "params": {}}).encode("utf-8")

            cases = [
                ({"Content-Type": "text/plain"}, 415),
                ({"Content-Type": "application/json", "Origin": "https://evil.example"}, 403),
                ({"Content-Type": "application/json", "Origin": "http://localhost:3000"}, 403),
                ({"Content-Type": "application/json", "Origin": "null"}, 403),
                ({"Content-Type": "application/json", "Sec-Fetch-Site": "cross-site"}, 403),
                ({"Content-Type": "application/json", "Host": f"evil.example:{hub.port}"}, 403),
            ]
            for headers, expected_status in cases:
                req = urllib.request.Request(
                    f"{hub._internal_url}/api/rpc",
                    data=payload,
                    headers=headers,
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(req, timeout=3.0)
                self.assertEqual(ctx.exception.code, expected_status, f"Expected {expected_status} for headers={headers}")
                ctx.exception.close()

            allowed_req = urllib.request.Request(
                f"{hub._internal_url}/api/rpc",
                data=payload,
                headers={
                    "Content-Type": "application/json; charset=utf-8",
                    "Origin": f"http://agent-tracker.localhost:{hub.port}",
                },
                method="POST",
            )
            with urllib.request.urlopen(allowed_req, timeout=3.0) as resp:
                self.assertEqual(resp.status, 200)
                data = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(data["ok"])
        finally:
            hub.shutdown()

    def test_broadcast_state_serializes_and_enqueues_in_order(self) -> None:
        hub = TrackerRuntime(host="127.0.0.1", port=0)
        client_q: queue.Queue[str | None] = queue.Queue(maxsize=16)
        with hub._clients_lock:
            hub._sse_clients.append(client_q)

        wf_id, _ = hub.store.init_workflow("Order test", ["Step 1"])
        hub.store.update_step(wf_id, 1, "running", "v1")

        orig_enqueue = TrackerRuntime._enqueue_sse_payload
        first_enqueue_entered = threading.Event()
        release_first_enqueue = threading.Event()
        call_count = 0

        def slow_first_enqueue(clients, payload):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                first_enqueue_entered.set()
                release_first_enqueue.wait(timeout=2.0)
            orig_enqueue(clients, payload)

        with mock.patch.object(TrackerRuntime, "_enqueue_sse_payload", side_effect=slow_first_enqueue):
            t1 = threading.Thread(target=lambda: hub.broadcast_state(wf_id, delta=True))
            t1.start()
            self.assertTrue(first_enqueue_entered.wait(timeout=2.0))

            hub.store.update_step(wf_id, 1, "done", "v2")
            t2 = threading.Thread(target=lambda: hub.broadcast_state(wf_id, delta=True))
            t2.start()
            time.sleep(0.05)
            release_first_enqueue.set()
            t1.join(timeout=2.0)
            t2.join(timeout=2.0)

        frame1 = json.loads(client_q.get_nowait())
        frame2 = json.loads(client_q.get_nowait())
        self.assertEqual(frame1["workflow"]["steps"][0]["detail"], "v1")
        self.assertEqual(frame2["workflow"]["steps"][0]["detail"], "v2")

    def test_windows_server_bind_disables_reuse_and_sets_exclusive_opt(self) -> None:
        mock_sock = mock.MagicMock()
        mock_server = _ReusableThreadingHTTPServer.__new__(_ReusableThreadingHTTPServer)
        mock_server.allow_reuse_address = True
        mock_server.socket = mock_sock

        with (
            mock.patch("agent_tracker_mcp.server.os.name", "nt"),
            mock.patch.object(socket, "SO_EXCLUSIVEADDRUSE", 0xFFFFFFFC, create=True),
            mock.patch("agent_tracker_mcp.server.ThreadingHTTPServer.server_bind", autospec=True) as super_bind,
        ):
            mock_server.server_bind()
            self.assertFalse(mock_server.allow_reuse_address)
            mock_sock.setsockopt.assert_called_once_with(socket.SOL_SOCKET, 0xFFFFFFFC, 1)
            super_bind.assert_called_once_with(mock_server)

    def test_post_rpc_type_errors_return_400_and_retry_is_idempotent(self) -> None:
        hub = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=1.0)
        client = None
        try:
            self.assertTrue(hub.start())
            client = TrackerRuntime(host="127.0.0.1", port=hub.port, sse_heartbeat=1.0)
            self.assertFalse(client.start())

            wf_id = client.call("init_workflow", {"t": "Validation & Idempotency", "st": ["S1"]})["workflow_id"]

            # BE-06: Malformed parameter types must return HTTP 400 (not 500).
            bad_payloads = [
                {"action": "update_step", "params": {"wf": wf_id, "s": "running"}},
                {"action": "update_step", "params": {"wf": wf_id, "i": True, "s": "running"}},
                {"action": "init_workflow", "params": {"t": "Bad steps", "st": "abc"}},
                {"action": "log_event", "params": {"wf": wf_id, "m": 123}},
                {"action": "report_file_activity", "params": {"wf": wf_id, "ag": "Main Agent", "a": 99, "f": "x.py"}},
            ]
            for item in bad_payloads:
                req = urllib.request.Request(
                    f"{hub._internal_url}/api/rpc",
                    data=json.dumps(item).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(req, timeout=3.0)
                self.assertEqual(ctx.exception.code, 400, f"Expected 400 for payload={item}")
                ctx.exception.close()

            # BE-08: Sending same request_id twice deduplicates non-idempotent add_step/log_event.
            dup_req_id = "req-fixed-123"
            step_res_1 = client._post_rpc_to_hub("add_step", {"wf": wf_id, "t": "Inserted Once"}, request_id=dup_req_id)
            step_res_2 = client._post_rpc_to_hub("add_step", {"wf": wf_id, "t": "Inserted Once"}, request_id=dup_req_id)
            self.assertEqual(step_res_1["id"], step_res_2["id"])
            wf_state = hub.store.get_workflow_state(wf_id)
            assert wf_state is not None
            self.assertEqual(len(wf_state["steps"]), 2)

            # Retry exception cleanup closes and clears stale _rpc_conn.
            with mock.patch.object(client, "_send_rpc_once", side_effect=OSError("boom")):
                with self.assertRaises(OSError):
                    client._post_rpc_to_hub("log_event", {"wf": wf_id, "m": "fail"}, request_id="req-fail")
            self.assertIsNone(client._rpc_conn)
        finally:
            if client is not None:
                client.shutdown()
            hub.shutdown()

    def test_promote_to_hub_closes_stale_client_rpc_conn(self) -> None:
        hub1 = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=1.0)
        client = None
        try:
            self.assertTrue(hub1.start())
            port = hub1.port
            client = TrackerRuntime(host="127.0.0.1", port=port, sse_heartbeat=1.0)
            self.assertFalse(client.start())
            client.call("init_workflow", {"t": "Warm conn", "st": ["S1"]})
            self.assertIsNotNone(client._rpc_conn)

            hub1.shutdown()
            self.assertTrue(client.start())
            self.assertIsNone(client._rpc_conn)
        finally:
            if client is not None:
                client.shutdown()
            hub1.shutdown()

    def test_keepalive_rpc_connection_reuse_and_stale_recovery(self) -> None:
        hub = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=1.0)
        client = None
        try:
            self.assertTrue(hub.start())
            client = TrackerRuntime(host="127.0.0.1", port=hub.port, sse_heartbeat=1.0)
            self.assertFalse(client.start())

            wf_id = client.call("init_workflow", {"t": "KeepAlive", "st": ["One", "Two"]})["workflow_id"]
            first_conn = client._rpc_conn
            self.assertIsNotNone(first_conn)

            client.call("update_step", {"wf": wf_id, "i": 1, "s": "running", "d": "Working"})
            self.assertIs(client._rpc_conn, first_conn)

            # Force-close underlying socket to simulate stale keep-alive connection and verify transparent recovery.
            first_conn.close()
            client.call("update_step", {"wf": wf_id, "i": 2, "s": "running", "d": "Recovered"})
            state = client.call("get_workflow_state", {"wf": wf_id})
            self.assertEqual(state["steps"][1]["status"], "running")
        finally:
            if client is not None:
                client.shutdown()
            hub.shutdown()


@unittest.skipUnless(shutil.which("node"), "Node.js is required to execute dashboard JS tests")
class DashboardScriptTests(unittest.TestCase):
    """Runtime JS behavior tests executed directly against dashboard.html <script>."""

    def test_dashboard_graph_signatures_and_step_files(self) -> None:
        dashboard_path = (
            Path(__file__).resolve().parent.parent
            / "src"
            / "agent_tracker_mcp"
            / "static"
            / "dashboard.html"
        )
        html = dashboard_path.read_text(encoding="utf-8")
        match = re.search(r"<script>([\s\S]*)</script>", html)
        self.assertIsNotNone(match)
        script_src = match.group(1)

        harness = r"""
const fs = require('fs');
const vm = require('vm');
const assert = require('assert');

const scriptSrc = fs.readFileSync(process.argv[1], 'utf8');

function makeEl(id = '') {
  const cls = new Set();
  const attrs = new Map();
  let htmlVal = '';
  const el = {
    id,
    tagName: 'DIV',
    style: {},
    dataset: {},
    children: [],
    scrollTop: 0,
    scrollHeight: 100,
    clientHeight: 100,
    clientWidth: 1200,
    offsetWidth: 248,
    offsetHeight: 120,
    textContent: '',
    get className() { return Array.from(cls).join(' '); },
    set className(v) {
      cls.clear();
      String(v || '').split(/\s+/).filter(Boolean).forEach(x => cls.add(x));
    },
    get innerHTML() { return htmlVal; },
    set innerHTML(v) { htmlVal = String(v); },
    hidden: false,
    classList: {
      add: (...a) => a.forEach(x => cls.add(x)),
      remove: (...a) => a.forEach(x => cls.delete(x)),
      toggle: (x, force) => {
        if (force === undefined) { if (cls.has(x)) cls.delete(x); else cls.add(x); }
        else if (force) cls.add(x); else cls.delete(x);
      },
      contains: (x) => cls.has(x),
    },
    setAttribute: (k, v) => attrs.set(k, String(v)),
    getAttribute: (k) => (attrs.has(k) ? attrs.get(k) : null),
    removeAttribute: (k) => attrs.delete(k),
    appendChild: () => {},
    insertBefore: () => {},
    remove: () => {},
    focus: () => {},
    blur: () => {},
    addEventListener: () => {},
    querySelector: (sel) => {
      if (sel === '.step-head[role="button"]' && htmlVal.includes('class="step-head" role="button"')) {
        if (!el._stepHeadEl) el._stepHeadEl = makeEl();
        return el._stepHeadEl;
      }
      return null;
    },
    querySelectorAll: () => [],
    closest: () => null,
    getBoundingClientRect: () => ({ left: 0, top: 0, width: 1200, height: 800 }),
  };
  return el;
}

const elCache = new Map();
const getById = (id) => {
  if (!elCache.has(id)) elCache.set(id, makeEl(id));
  return elCache.get(id);
};

let evtSourceInst = null;
const sandbox = {
  console,
  Math,
  Date,
  Number,
  String,
  Boolean,
  Array,
  Object,
  Map,
  Set,
  JSON,
  Error,
  Infinity,
  NaN,
  isFinite,
  parseFloat,
  AbortController,
  performance: { now: () => 1000 },
  matchMedia: () => ({ matches: false, addEventListener: () => {} }),
  localStorage: { getItem: () => null, setItem: () => {} },
  requestAnimationFrame: () => 1,
  cancelAnimationFrame: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  setInterval: () => 1,
  clearInterval: () => {},
  addEventListener: () => {},
  removeEventListener: () => {},
  fetch: () => Promise.resolve({ json: () => Promise.resolve({ checked: true, update_available: false }) }),
  EventSource: function() { evtSourceInst = {}; return evtSourceInst; },
  ResizeObserver: undefined,
  MutationObserver: undefined,
  document: {
    getElementById: getById,
    createElement: () => makeEl(),
    createElementNS: () => makeEl(),
    querySelectorAll: () => [],
    querySelector: () => null,
    addEventListener: () => {},
    activeElement: null,
  },
  window: null,
};
sandbox.window = sandbox;

vm.runInNewContext(
  scriptSrc + '\nthis.__getNodeEls = () => nodeEls;\nthis.__getInspBody = () => document.getElementById("insp-body");\nthis.__getCam = () => ({ zoom, followMode, followManuallyDisabled, panX, panY });\nthis.__setManualZoom = (z) => { zoom = z; followMode = false; followManuallyDisabled = true; };',
  sandbox
);

const wf = {
  id: 'wf-1',
  status: 'running',
  default_agent: 'Main Agent',
  client_name: 'antigravity',
  updated_at: '10:00:00',
  agents: {
    'Main Agent': { name: 'Main Agent', parent: null, status: 'running', current_step_title: 'Step 1', current_detail: '', active_file: 'a.py', active_action: 'read' }
  },
  steps: [
    { id: 1, agent: 'Main Agent', title: 'Read files', status: 'done', detail: 'Checked a.py', active_file: 'a.py', file_action: 'read', duration_sec: 1.2 },
    { id: 2, agent: 'Main Agent', title: 'Pending step', status: 'pending', detail: 'Waiting...', active_file: '', file_action: '', duration_sec: null }
  ],
  file_activities: [
    { id: 'act-1', ts: '10:00:00', agent: 'Main Agent', parent_agent: '', step_id: 1, action: 'read', file_path: 'a.py', detail: 'First read' },
    { id: 'act-2', ts: '10:00:01', agent: 'Main Agent', parent_agent: '', step_id: 1, action: 'read', file_path: 'a.py', detail: 'Second read' }
  ],
  logs: [
    { ts: '10:00:00', level: 'info', agent: 'Main Agent', message: 'Started' }
  ]
};

const nodes = sandbox.buildAgentGraph(wf);
const step1 = nodes.find(n => n.id === 'step-1');
const step2 = nodes.find(n => n.id === 'step-2');
assert.ok(step1, 'step-1 must exist');
assert.ok(step2, 'step-2 must exist');
assert.strictEqual(step1.files.length, 1, 'duplicate read in step-1 should deduplicate');
assert.strictEqual(step1.files[0].count, 2, 'deduplicated activity count should be 2');
assert.strictEqual(step2.files.length, 0, 'pending step-2 must not inherit step-1 ownerFiles');

const sigBeforeLog = sandbox.computeGraphSignature(wf);
const feedBeforeLog = sandbox.computeInspectorFeedSignature(wf);
wf.updated_at = '10:00:05';
wf.logs.push({ ts: '10:00:05', level: 'info', agent: 'Main Agent', message: 'Pure log line' });
const sigAfterLog = sandbox.computeGraphSignature(wf);
const feedAfterLog = sandbox.computeInspectorFeedSignature(wf);
assert.strictEqual(sigAfterLog, sigBeforeLog, 'log_event alone must not change graph signature');
assert.notStrictEqual(feedAfterLog, feedBeforeLog, 'log_event must change inspector feed signature');

const pts = sandbox.computeEdgeBezierPoints({ x: 100, y: 100, w: 280, h: 120 }, { x: 468, y: 100, w: 248, h: 100 }, 'right', 0);
assert.strictEqual(pts.x1, 380);
assert.strictEqual(pts.x2, 468);
assert.ok(sandbox.estHeight(step2) >= 64);

// Test workflow_delta merging and sidebar signature stability.
const oldWf = {
  id: 'wf-0',
  task_title: 'Old Task',
  status: 'done',
  completed_steps: 1,
  total_steps: 1,
  conversation_id: 'c1',
  steps: [{ id: 1, title: 'S1', status: 'done' }],
  agents: {},
  file_activities: [],
  logs: [],
};
sandbox.applySnapshotPayload({ active_workflow_id: 'wf-1', workflows: [wf, oldWf] });
const sideSig1 = sandbox.computeSidebarSignature([wf, oldWf], 'wf-1');
const updatedWf1 = Object.assign({}, wf, { updated_at: '10:00:09', logs: [...wf.logs, { ts: '10:00:09', agent: 'Main Agent', message: 'Log' }] });
sandbox.applySnapshotPayload({
  type: 'workflow_delta',
  active_workflow_id: 'wf-1',
  workflow_ids: ['wf-1', 'wf-0'],
  workflow: updatedWf1,
});
const sideSig2 = sandbox.computeSidebarSignature([updatedWf1, oldWf], 'wf-1');
assert.strictEqual(sideSig2, sideSig1, 'sidebar signature must ignore log/timestamp updates');
assert.strictEqual(sandbox.getSelectedWorkflow().logs.length, updatedWf1.logs.length, 'workflow_delta must update selected workflow in place');

// FE-01: Action node IDs stay stable (no array idx) when new activities arrive.
const wfAct = {
  id: 'wf-act',
  status: 'running',
  default_agent: 'Main Agent',
  client_name: 'antigravity',
  agents: { 'Main Agent': { name: 'Main Agent', parent: null, status: 'running' } },
  steps: [{ id: 1, agent: 'Main Agent', title: 'S1', status: 'running' }],
  file_activities: [
    { id: 'act-1', ts: '10:00:00', agent: 'Main Agent', parent_agent: '', step_id: 1, action: 'read', file_path: 'a.py', detail: 'First' }
  ],
  logs: [],
};
const nodesBefore = sandbox.buildAgentGraph(wfAct);
const act1Before = nodesBefore.find(n => n.filePath === 'a.py');
assert.strictEqual(act1Before.id, 'act-1-act-1');
sandbox.mountGraph(nodesBefore, 'wf-act');
const act1ElBefore = sandbox.__getNodeEls().get('act-1-act-1');
assert.ok(act1ElBefore, 'mounted action card must exist in nodeEls');

wfAct.file_activities.push({ id: 'act-2', ts: '10:00:01', agent: 'Main Agent', parent_agent: '', step_id: 1, action: 'edit', file_path: 'b.py', detail: 'Second' });
const nodesAfter = sandbox.buildAgentGraph(wfAct);
const act1After = nodesAfter.find(n => n.filePath === 'a.py');
const act2After = nodesAfter.find(n => n.filePath === 'b.py');
assert.strictEqual(act1After.id, 'act-1-act-1', 'existing action node ID must not shift on newer activity');
assert.strictEqual(act2After.id, 'act-1-act-2');
sandbox.mountGraph(nodesAfter, 'wf-act');
assert.strictEqual(sandbox.__getNodeEls().get('act-1-act-1'), act1ElBefore, 'DOM node for existing action card must be reused');

// FE-02: Step cards do not nest <button> inside role="button"; pods have aria-label; inspector rows are keyboard-accessible.
const rootEl = sandbox.__getNodeEls().get('Main Agent');
const stepEl = sandbox.__getNodeEls().get('step-1');
assert.strictEqual(rootEl.getAttribute('role'), 'button');
assert.ok(rootEl.getAttribute('aria-label'), 'agent pod must have descriptive aria-label');
assert.strictEqual(stepEl.getAttribute('role'), null, 'node-step-card must not wrap button in outer role=button');
assert.strictEqual(stepEl.getAttribute('tabindex'), null);
assert.ok(stepEl._stepHeadEl, 'step-head must act as accessible sibling button trigger');
assert.ok(stepEl._stepHeadEl.getAttribute('aria-label'), 'step-head must have descriptive aria-label');

sandbox.renderInspector(nodesAfter, wfAct);
assert.ok(getById('insp-body').innerHTML.includes('class="step-row clickable status-running" role="button" tabindex="0"'));

// FE-03: estHeight(root) and estHeight(subagent) match rendered header bounds (>= 70 / >= 64).
const rootPod = nodesAfter.find(n => n.isRootCenter);
assert.ok(sandbox.estHeight({ isRootCenter: true, nodeType: 'agent', stepTitle: '', activeFile: '' }) >= 70);
assert.ok(sandbox.estHeight({ isRootCenter: false, nodeType: 'agent', stepTitle: '', activeFile: '' }) >= 64);
assert.ok(sandbox.estHeight(rootPod) >= 70);

// FE-04: Toggling panel while Follow is off preserves manual zoom instead of resetting via fitView.
sandbox.__setManualZoom(1.75);
sandbox.applyPanelStates({ recenter: true });
assert.strictEqual(sandbox.__getCam().zoom, 1.75, 'manual zoom must be preserved on panel toggle when Follow is off');

// FE-05: Malformed SSE JSON frame must not crash evtSource.onmessage.
assert.doesNotThrow(() => {
  evtSourceInst.onmessage({ data: '{not valid json' });
});

// FE-06: Signature includes step title & agent detail, and buildAgentGraph picks latest activeFile.
const wfLatestFile = {
  id: 'wf-sig',
  status: 'running',
  default_agent: 'Main Agent',
  agents: { 'Main Agent': { name: 'Main Agent', parent: null, status: 'running', current_step_title: 'OldT', current_detail: 'OldD', active_file: '' } },
  steps: [{ id: 1, agent: 'Main Agent', title: 'Step A', status: 'running' }],
  file_activities: [
    { id: 'f1', ts: '10:00:00', agent: 'Main Agent', step_id: 1, action: 'read', file_path: 'first.py' },
    { id: 'f2', ts: '10:00:01', agent: 'Main Agent', step_id: 1, action: 'edit', file_path: 'latest.py' },
  ],
  logs: [],
};
const sigA = sandbox.computeGraphSignature(wfLatestFile);
wfLatestFile.steps[0].title = 'Step A Renamed';
assert.notStrictEqual(sandbox.computeGraphSignature(wfLatestFile), sigA, 'computeGraphSignature must detect step.title change');
const sigB = sandbox.computeGraphSignature(wfLatestFile);
wfLatestFile.agents['Main Agent'].current_detail = 'NewD';
assert.notStrictEqual(sandbox.computeGraphSignature(wfLatestFile), sigB, 'computeGraphSignature must detect agent.current_detail change');
const latestNodes = sandbox.buildAgentGraph(wfLatestFile);
assert.strictEqual(latestNodes.find(n => n.id === 'Main Agent').activeFile, 'latest.py', 'must prefer newest activity file over oldest');

// FE-07: Clearing selection renders empty-state in Inspector immediately without falling back to Main Agent.
sandbox.applySnapshotPayload({ active_workflow_id: 'wf-act', workflows: [wfAct] });
sandbox.renderAll();
sandbox.selectNodeById('Main Agent');
assert.strictEqual(getById('insp-name').textContent, 'Main Agent');
sandbox.clearCardSelection();
assert.strictEqual(getById('insp-name').textContent, 'Chưa chọn card');
assert.ok(getById('insp-body').innerHTML.includes('Chọn một card trên đồ thị'));
sandbox.setRightPanelOpen(true);
assert.strictEqual(getById('insp-name').textContent, 'Chưa chọn card');
"""
        with tempfile.TemporaryDirectory() as tmpdir:
            js_path = Path(tmpdir) / "dashboard_extracted.js"
            js_path.write_text(script_src, encoding="utf-8")
            proc = subprocess.run(
                ["node", "-e", harness, str(js_path)],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, f"Node JS harness failed:\nSTDOUT:{proc.stdout}\nSTDERR:{proc.stderr}")


class InstallerTests(unittest.TestCase):
    """Tests for safe MCP config auto-install helpers."""

    def test_create_merge_backup_skip_and_force(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg_path = Path(tmpdir) / "mcp_config.json"
            entry = build_server_entry(local=False)

            # 1. Create new config file.
            status, bak = install_to_config(cfg_path, entry)
            self.assertEqual(status, "created")
            self.assertIsNone(bak)
            data = json.loads(cfg_path.read_text(encoding="utf-8"))
            self.assertIn("agent-tracker", data["mcpServers"])

            # 2. Preserve existing servers on merge and create .bak backup.
            cfg_path.write_text(
                json.dumps({"mcpServers": {"other": {"command": "echo"}}}, indent=2),
                encoding="utf-8",
            )
            status, bak = install_to_config(cfg_path, entry)
            self.assertEqual(status, "updated")
            self.assertIsNotNone(bak)
            self.assertTrue(bak.exists())
            merged = json.loads(cfg_path.read_text(encoding="utf-8"))
            self.assertIn("other", merged["mcpServers"])
            self.assertIn("agent-tracker", merged["mcpServers"])

            # 3. Skip when already present unless force=True.
            status, _ = install_to_config(cfg_path, {"command": "custom"})
            self.assertEqual(status, "skipped")

            status, _ = install_to_config(cfg_path, {"command": "custom"}, force=True)
            self.assertEqual(status, "overwritten")
            forced = json.loads(cfg_path.read_text(encoding="utf-8"))
            self.assertEqual(forced["mcpServers"]["agent-tracker"]["command"], "custom")

    def test_invalid_json_raises_value_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg_path = Path(tmpdir) / "bad.json"
            cfg_path.write_text("{bad json", encoding="utf-8")
            with self.assertRaises(ValueError):
                install_to_config(cfg_path, build_server_entry())

    def test_install_ui_launcher_creates_executable(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            bin_dir = Path(tmpdir) / "bin"
            launcher = install_ui_launcher(bin_dir)
            self.assertTrue(launcher.exists())
            self.assertTrue(launcher.name.startswith("agent-tracker-dashboard"))
            content = launcher.read_text(encoding="utf-8")
            self.assertIn("agent-tracker.localhost", content)
            self.assertTrue(launcher.stat().st_mode & 0o111)

    def test_main_prints_dashboard_access_info(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg_path = Path(tmpdir) / "mcp_config.json"
            bin_dir = Path(tmpdir) / "bin"
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = installer_main(
                    ["--config", str(cfg_path), "--bin-dir", str(bin_dir), "--dry-run"]
                )
            self.assertEqual(rc, 0)
            output = buf.getvalue()
            self.assertIn("Next steps:", output)
            self.assertIn("agent-tracker-dashboard", output)
            self.assertIn("http://agent-tracker.localhost:8765", output)
            self.assertIn("http://127.0.0.1:8765", output)

    def test_install_gemini_rules_create_append_update_and_skip(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            rules_path = Path(tmpdir) / "GEMINI.md"

            # 1. Create new rules file.
            status, bak = install_gemini_rules(rules_path)
            self.assertEqual(status, "created")
            self.assertIsNone(bak)
            content = rules_path.read_text(encoding="utf-8")
            self.assertIn(RULES_START_MARKER, content)
            self.assertIn(RULES_END_MARKER, content)
            self.assertIn("init_workflow(t, st, ag?)", content)
            self.assertIn('update_step(i=1, s="running"', content)

            # 2. Append to existing custom rules and create .bak backup.
            rules_path.write_text("# My Personal Rules\n- Always reply concisely.\n", encoding="utf-8")
            status, bak = install_gemini_rules(rules_path)
            self.assertEqual(status, "appended")
            self.assertIsNotNone(bak)
            self.assertTrue(bak.exists())
            appended = rules_path.read_text(encoding="utf-8")
            self.assertIn("# My Personal Rules", appended)
            self.assertIn("Always reply concisely.", appended)
            self.assertIn(AGENT_TRACKER_RULES_BLOCK, appended)

            # 3. Skip when already up to date (idempotent).
            status, _ = install_gemini_rules(rules_path)
            self.assertEqual(status, "skipped")
            self.assertEqual(rules_path.read_text(encoding="utf-8").count(RULES_START_MARKER), 1)

            # 4. Update only between markers when outdated, preserving surrounding text.
            stale = (
                "# Top Rule\n\n"
                f"{RULES_START_MARKER}\nold rules here\n{RULES_END_MARKER}\n\n"
                "# Bottom Rule\n"
            )
            rules_path.write_text(stale, encoding="utf-8")
            status, dry_bak = install_gemini_rules(rules_path, dry_run=True)
            self.assertEqual(status, "updated")
            self.assertIsNone(dry_bak)
            self.assertIn("old rules here", rules_path.read_text(encoding="utf-8"))

            status, bak = install_gemini_rules(rules_path)
            self.assertEqual(status, "updated")
            self.assertIsNotNone(bak)
            updated = rules_path.read_text(encoding="utf-8")
            self.assertIn("# Top Rule", updated)
            self.assertIn("# Bottom Rule", updated)
            self.assertNotIn("old rules here", updated)
            self.assertIn(AGENT_TRACKER_RULES_BLOCK, updated)

    def test_main_installs_gemini_rules_with_rules_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg_path = Path(tmpdir) / "mcp_config.json"
            rules_path = Path(tmpdir) / "GEMINI.md"
            bin_dir = Path(tmpdir) / "bin"
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = installer_main(
                    [
                        "--config",
                        str(cfg_path),
                        "--rules-path",
                        str(rules_path),
                        "--bin-dir",
                        str(bin_dir),
                        "--yes",
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertTrue(rules_path.exists())
            self.assertIn(RULES_START_MARKER, rules_path.read_text(encoding="utf-8"))
            self.assertIn("[OK] Antigravity Rules", buf.getvalue())

    def test_build_server_entry_local_preserves_symlinked_venv_bin(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            real_bin = root / "sys_bin"
            venv_bin = root / ".venv" / "bin"
            real_bin.mkdir(parents=True)
            venv_bin.mkdir(parents=True)

            real_python = real_bin / "python3.14"
            real_python.write_text("", encoding="utf-8")
            venv_python = venv_bin / "python"
            try:
                venv_python.symlink_to(real_python)
            except OSError:
                self.skipTest("Symlinks are not permitted in this environment")

            exe_name = "agent-tracker-mcp.exe" if os.name == "nt" else "agent-tracker-mcp"
            venv_exe = venv_bin / exe_name
            venv_exe.write_text("", encoding="utf-8")

            with mock.patch("agent_tracker_mcp.installer.sys.executable", str(venv_python)):
                entry = build_server_entry(local=True)
            self.assertEqual(entry["command"], str(venv_exe))

    def test_inf02_inf03_inf04_rules_markers_and_windows_launcher(self) -> None:
        self.assertIn('`"running"` and `"pending"`', AGENT_TRACKER_RULES_BLOCK)

        # INF-03: Windows .cmd uses CRLF without double CR and supports py -3 fallback.
        with tempfile.TemporaryDirectory() as tmpdir:
            bin_dir = Path(tmpdir) / "winbin"
            with mock.patch("agent_tracker_mcp.installer.platform.system", return_value="Windows"):
                cmd_path = install_ui_launcher(bin_dir)
            self.assertEqual(cmd_path.name, "agent-tracker-dashboard.cmd")
            raw = cmd_path.read_bytes()
            self.assertIn(b"\r\n", raw)
            self.assertNotIn(b"\r\r\n", raw)
            self.assertIn(b"py -3", raw)

        # INF-04: Corrupted, reversed, or duplicated rule markers raise ValueError instead of duplicating blocks.
        with tempfile.TemporaryDirectory() as tmpdir:
            rules_path = Path(tmpdir) / "GEMINI.md"
            for bad_content in [
                f"{RULES_START_MARKER}\nmissing end\n",
                f"{RULES_END_MARKER}\nreversed\n{RULES_START_MARKER}\n",
                f"{AGENT_TRACKER_RULES_BLOCK}\n\n{AGENT_TRACKER_RULES_BLOCK}\n",
            ]:
                rules_path.write_text(bad_content, encoding="utf-8")
                with self.assertRaises(ValueError):
                    install_gemini_rules(rules_path)


class Batch3BackendAndMcpTests(unittest.TestCase):
    """Batch 3 unit and integration tests for BE-09..12, store validation, HTTP/SSE, and MCP tools."""

    def test_store_caps_blank_titles_reopen_reset_and_delta_fallback(self) -> None:
        store = WorkflowStore(max_steps_per_workflow=3, max_agents_per_workflow=2)
        with self.assertRaises(ValueError):
            store.init_workflow("Empty step", ["Valid", "   "])
        with self.assertRaises(ValueError):
            store.init_workflow("Too many", ["S1", "S2", "S3", "S4"])

        wf_id, _ = store.init_workflow("Reopenable", ["S1", "S2"], workflow_id="wf-fixed")
        store.update_step(wf_id, 1, "error", "Transient boom", agent_name="Worker-A")
        # Agent cap = 2 (Main Agent + Worker-A already present).
        with self.assertRaises(ValueError):
            store.update_step(wf_id, 2, "running", "Exceed agent cap", agent_name="Worker-B")

        # Reset error step back to pending and confirm delta fallback on unknown workflow.
        reset_step = store.update_step(wf_id, 1, "pending")
        self.assertEqual(reset_step["status"], "pending")
        self.assertIsNone(reset_step["started_ts"])
        delta_missing = json.loads(store.get_workflow_delta_json("wf-does-not-exist"))
        self.assertIn("workflows", delta_missing)

        # Finish workflow and verify invalid status rejected; then reopen with same workflow_id.
        with self.assertRaises(ValueError):
            store.finish_workflow(wf_id, status="running")
        done = store.finish_workflow(wf_id, status="done", summary="All green")
        self.assertEqual(done["status"], "done")

        store.add_step(wf_id, "S3")
        with self.assertRaises(ValueError):
            store.add_step(wf_id, "S4")

        reopened_id, reopened = store.init_workflow("Reopened run", ["Fresh"], workflow_id=wf_id)
        self.assertEqual(reopened_id, wf_id)
        self.assertEqual(reopened["status"], "running")
        self.assertEqual(reopened["total_steps"], 1)

    def test_mcp_tool_validation_normalization_and_client_metadata(self) -> None:
        import agent_tracker_mcp as entry

        # Isolated runtime store so we don't pollute anything external.
        iso_store = WorkflowStore()
        iso_runtime = TrackerRuntime(host="127.0.0.1", port=0, store=iso_store)
        iso_runtime._is_hub = True  # In-process dispatch without binding socket.

        with (
            mock.patch.object(entry, "runtime", iso_runtime),
            mock.patch.object(entry, "_runtime_started", True),
            mock.patch.object(entry, "_current_workflow_id", None),
            mock.patch.object(entry, "_url_announced", False),
        ):
            self.assertTrue(entry.update_step(1, "running").startswith("err:"))
            self.assertTrue(entry.finish_workflow("bogus").startswith("err:"))
            self.assertEqual(entry.get_workflow_state(), "none")

            init_res = entry.init_workflow("Test MCP", ["Step One"])
            self.assertTrue(init_res.startswith("ok wf-"))
            self.assertTrue(entry._url_announced)
            self.assertIn("http://", init_res)

            # BE-10: Reject `a` without `f`; accept normalized `.strip().lower()` values.
            self.assertEqual(
                entry.update_step(1, " RUNNING ", a=" READ "),
                "err: f is required when a is provided",
            )
            self.assertEqual(entry.update_step(1, " RUNNING ", f="a.py", a=" READ "), "ok")
            self.assertEqual(entry.log_event("Heads up", lv=" WARN "), "ok")

            # finish_workflow guards duration_sec=None without printing "Nones".
            with mock.patch.object(
                iso_runtime,
                "call",
                return_value={"status": "done", "duration_sec": None},
            ):
                fin = entry.finish_workflow(" DONE ")
            self.assertEqual(fin, "ok done")

        # Client metadata detection across IDEs + camelCase clientInfo.
        class _ClientInfo:
            def __init__(self, name: str, version: str) -> None:
                self.name = name
                self.version = version

        class _Params:
            def __init__(self, client_info: Any) -> None:
                self.clientInfo = client_info

        class _Ctx:
            class _Session:
                client_params = _Params(_ClientInfo("vscode-host", "1.2.3"))
            session = _Session()

        env_cases = [
            ({"CURSOR_TRACE_ID": "1"}, "cursor"),
            ({"WINDSURF_IPC_HOOK": "/tmp/ws"}, "windsurf"),
            ({"CLAUDECODE": "1"}, "claude-code"),
            ({"GEMINI_CLI": "1"}, "gemini-cli"),
            ({"CODEX_THREAD_ID": "t-1"}, "codex"),
        ]
        for extra_env, expected_name in env_cases:
            with mock.patch.dict(os.environ, extra_env, clear=True):
                cname, cver = entry._extract_client_metadata(_Ctx())
            self.assertEqual(cname, expected_name)
            self.assertEqual(cver, "1.2.3")

    def test_port_bounds_and_bind_all_display_host(self) -> None:
        with mock.patch.dict(
            os.environ,
            {"AGENT_TRACKER_HOST": "0.0.0.0", "AGENT_TRACKER_PORT": "99999"},
            clear=True,
        ):
            host, port, _ = get_config_from_env()
            self.assertEqual(host, "0.0.0.0")
            self.assertEqual(port, 8765)
            self.assertEqual(get_dashboard_url(), "http://agent-tracker.localhost:8765")
            rt = TrackerRuntime()
            self.assertEqual(rt.display_host, "agent-tracker.localhost")
            self.assertEqual(rt.port, 8765)

        with self.assertRaises(ValueError):
            TrackerRuntime(port=70000)

    def test_http_errors_sse_heartbeat_capacity_drop_oldest_and_failover(self) -> None:
        with mock.patch.dict(os.environ, {"AGENT_TRACKER_SKIP_UPDATE_CHECK": "1"}, clear=False):
            hub = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=1.0)
            # Shorten heartbeat inside allowed >=0 check for fast test without triggering slow wait.
            hub.sse_heartbeat = 0.08
            self.assertTrue(hub.start())
        try:
            self.assertTrue(hub.get_update_status()["checked"])
            self.assertFalse(hub.get_update_status()["update_available"])

            # 404 on unknown GET/POST, 400 on malformed JSON and negative Content-Length, 413 oversized.
            conn = http.client.HTTPConnection("127.0.0.1", hub.port, timeout=3.0)
            conn.request("GET", "/does-not-exist")
            self.assertEqual(conn.getresponse().status, 404)
            conn.close()

            for body, headers, expected_status in [
                (b"{bad", {"Content-Type": "application/json"}, 400),
                (b"{}", {"Content-Type": "application/json", "Content-Length": "-5"}, 400),
            ]:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{hub.port}/api/rpc",
                    data=body,
                    headers=headers,
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(req, timeout=2.0)
                self.assertEqual(ctx.exception.code, expected_status)
                ctx.exception.close()

            # Check oversized body -> 413.
            raw_conn = http.client.HTTPConnection("127.0.0.1", hub.port, timeout=2.0)
            raw_conn.putrequest("POST", "/api/rpc")
            raw_conn.putheader("Content-Type", "application/json")
            raw_conn.putheader("Content-Length", str(MAX_POST_BODY_BYTES + 1))
            raw_conn.endheaders()
            self.assertEqual(raw_conn.getresponse().status, 413)
            raw_conn.close()

            # Verify SSE heartbeat `: ping\n\n` arrives.
            with urllib.request.urlopen(f"http://127.0.0.1:{hub.port}/events", timeout=2.0) as sse_resp:
                initial_line = sse_resp.readline().decode("utf-8")
                self.assertTrue(initial_line.startswith("data: "))
                sse_resp.readline()
                ping_line = sse_resp.readline().decode("utf-8")
                self.assertEqual(ping_line, ": ping\n")

            # Verify queue.Full drops oldest message without blocking broadcast.
            full_q: queue.Queue[str | None] = queue.Queue(maxsize=1)
            full_q.put_nowait("stale")
            with hub._clients_lock:
                hub._sse_clients.append(full_q)
            hub.broadcast_state()
            self.assertNotEqual(full_q.get_nowait(), "stale")
            with hub._clients_lock:
                if full_q in hub._sse_clients:
                    hub._sse_clients.remove(full_q)

            # Verify MAX_SSE_CLIENTS cap -> 503.
            dummy_qs: list[queue.Queue[str | None]] = [queue.Queue(maxsize=1) for _ in range(MAX_SSE_CLIENTS)]
            with hub._clients_lock:
                hub._sse_clients.extend(dummy_qs)
            try:
                with self.assertRaises(urllib.error.HTTPError) as cap_ctx:
                    urllib.request.urlopen(f"http://127.0.0.1:{hub.port}/events", timeout=2.0)
                self.assertEqual(cap_ctx.exception.code, 503)
                cap_ctx.exception.close()
            finally:
                with hub._clients_lock:
                    for dq in dummy_qs:
                        if dq in hub._sse_clients:
                            hub._sse_clients.remove(dq)

            # Concurrent Client failover race when Hub stops.
            port = hub.port
        finally:
            hub.shutdown()

        c1 = TrackerRuntime(host="127.0.0.1", port=port)
        c2 = TrackerRuntime(host="127.0.0.1", port=port)
        results: list[Any] = []
        errors: list[Exception] = []
        barrier = threading.Barrier(2)

        def worker(cli: TrackerRuntime, idx: int) -> None:
            try:
                barrier.wait(timeout=2.0)
                res = cli.call("init_workflow", {"t": f"Race {idx}", "st": ["Step 1"]})
                results.append(res)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        t1 = threading.Thread(target=worker, args=(c1, 1))
        t2 = threading.Thread(target=worker, args=(c2, 2))
        t1.start()
        t2.start()
        t1.join(timeout=5.0)
        t2.join(timeout=5.0)
        try:
            self.assertEqual(errors, [])
            self.assertEqual(len(results), 2)
            self.assertEqual(sum(1 for c in (c1, c2) if c._is_hub), 1)
        finally:
            c1.shutdown()
            c2.shutdown()


class Batch3InstallerHardeningTests(unittest.TestCase):
    """Cross-platform, BOM, backup slot, and CLI coverage for installer.py."""

    def test_cross_platform_claude_paths_and_detect_clients(self) -> None:
        fake_home = Path("/tmp/fakehome-agent-tracker")
        with mock.patch("agent_tracker_mcp.installer.Path.home", return_value=fake_home):
            with mock.patch("agent_tracker_mcp.installer.platform.system", return_value="Darwin"):
                self.assertIn("Library/Application Support/Claude", str(_claude_desktop_config_path()))
            with (
                mock.patch("agent_tracker_mcp.installer.platform.system", return_value="Windows"),
                mock.patch.dict(os.environ, {"APPDATA": "C:/Users/Test/AppData/Roaming"}, clear=False),
            ):
                self.assertTrue(str(_claude_desktop_config_path()).endswith("claude_desktop_config.json"))
            with mock.patch("agent_tracker_mcp.installer.platform.system", return_value="Linux"):
                self.assertIn(".config/Claude", str(_claude_desktop_config_path()))

            clients = detect_mcp_clients()
            self.assertEqual([label for label, _, _ in clients], ["Antigravity", "Cursor", "Claude Desktop"])

    def test_bom_json_backup_preservation_and_oserror_cli(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg = Path(tmpdir) / ".gemini" / "config" / "mcp_config.json"
            cfg.parent.mkdir(parents=True)
            # UTF-8 with BOM (common on Windows PowerShell).
            cfg.write_bytes(b"\xef\xbb\xbf" + json.dumps({"mcpServers": {"other": {"command": "x"}}}).encode("utf-8"))

            status1, bak1 = install_to_config(cfg, build_server_entry())
            self.assertEqual(status1, "updated")
            self.assertIsNotNone(bak1)
            self.assertTrue(bak1.name.endswith(".bak"))

            # Second write preserves original .bak and uses .bak.1.
            status2, bak2 = install_to_config(cfg, build_server_entry(local=True), force=True)
            self.assertEqual(status2, "overwritten")
            self.assertIsNotNone(bak2)
            self.assertTrue(bak2.name.endswith(".bak.1"))
            self.assertTrue(bak1.exists())
            self.assertTrue(bak2.exists())

            # Root / mcpServers wrong types fail with ValueError.
            bad_root = Path(tmpdir) / "list.json"
            bad_root.write_text("[]", encoding="utf-8")
            with self.assertRaises(ValueError):
                install_to_config(bad_root, build_server_entry())

            bad_servers = Path(tmpdir) / "bad_servers.json"
            bad_servers.write_text(json.dumps({"mcpServers": []}), encoding="utf-8")
            with self.assertRaises(ValueError):
                install_to_config(bad_servers, build_server_entry())

            # OSError in main suppresses Next steps summary and returns 1.
            out = io.StringIO()
            with (
                mock.patch("agent_tracker_mcp.installer.install_to_config", side_effect=PermissionError("denied")),
                redirect_stdout(out),
            ):
                rc = installer_main(
                    ["--config", str(cfg), "--no-rules", "--no-launcher", "--yes"]
                )
            self.assertEqual(rc, 1)
            self.assertNotIn("Next steps:", out.getvalue())

    def test_prompt_targets_and_cli_flags(self) -> None:
        clients = [
            ("Antigravity", Path("/tmp/a.json"), True),
            ("Cursor", Path("/tmp/c.json"), True),
        ]
        with mock.patch("builtins.input", return_value="2, invalid, 9, 2"):
            buf = io.StringIO()
            with redirect_stdout(buf):
                picked = _prompt_targets(clients)
        self.assertEqual(picked, [("Cursor", Path("/tmp/c.json"))])

        with mock.patch("builtins.input", return_value="a"):
            buf = io.StringIO()
            with redirect_stdout(buf):
                picked_all = _prompt_targets(clients)
        self.assertEqual(len(picked_all), 2)

        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            antigravity_cfg = root / ".gemini" / "config" / "mcp_config.json"
            rules_path = root / ".gemini" / "GEMINI.md"
            bin_dir = root / "bin"
            rc = installer_main(
                [
                    "--config",
                    str(antigravity_cfg),
                    "--rules-path",
                    str(rules_path),
                    "--bin-dir",
                    str(bin_dir),
                    "--repo-url",
                    "https://example.com/custom.git",
                    "--no-launcher",
                    "--yes",
                ]
            )
            self.assertEqual(rc, 0)
            written = json.loads(antigravity_cfg.read_text(encoding="utf-8"))
            self.assertIn("https://example.com/custom.git", " ".join(written["mcpServers"]["agent-tracker"]["args"]))
            self.assertTrue(rules_path.exists())


class ChromeHeadlessDomTests(unittest.TestCase):
    """Real browser DOM & interaction checks using local Chrome headless via Node CDP."""

    def test_real_dom_layout_contrast_xss_and_accessibility(self) -> None:
        chrome_bin = shutil.which("google-chrome") or shutil.which("chromium") or shutil.which("chromium-browser")
        node_bin = shutil.which("node")
        if not chrome_bin or not node_bin:
            self.skipTest("Chrome/Chromium or Node.js not available for headless CDP test")

        store = WorkflowStore()
        wf_id, _ = store.init_workflow(
            'Batch 3 DOM <img src=x onerror="window.__xss=1">',
            [
                "Running root step",
                "Pending contrast step",
                "Error check step",
            ],
        )
        store.update_step(wf_id, 1, "running", "Inspecting layout", active_file="src/app.py", file_action="edit")
        for idx in range(1, 7):
            store.report_file_activity(
                wf_id,
                "Main Agent",
                "read",
                f"src/file_{idx}.py",
                detail=f"Activity {idx}",
                step_index=1,
            )
        store.report_file_activity(wf_id, "Researcher", "search", "query", parent_agent="Main Agent")
        store.update_step(wf_id, 3, "error", "Simulated failure", agent_name="Reviewer")
        store.log_event(wf_id, "Helper standing by", agent_name="Idle Helper")

        with mock.patch.dict(os.environ, {"AGENT_TRACKER_SKIP_UPDATE_CHECK": "1"}, clear=False):
            runtime = TrackerRuntime(host="127.0.0.1", port=0, store=store)
            self.assertTrue(runtime.start())
        with runtime._update_lock:
            runtime._update_status = {
                "checked": True,
                "update_available": True,
                "update_cmd": "uv cache clean --force agent-tracker-mcp",
            }
        try:
            script_path = Path(__file__).resolve().parent / "test_dashboard_chrome_cdp.mjs"
            proc = subprocess.run(
                [node_bin, str(script_path), f"http://127.0.0.1:{runtime.port}/", chrome_bin],
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(
                proc.returncode,
                0,
                msg=f"Chrome CDP test failed:\nstdout={proc.stdout}\nstderr={proc.stderr}",
            )
            self.assertIn("CHROME_CDP_DOM_TESTS_OK", proc.stdout)
        finally:
            runtime.shutdown()


class SwarmAndSubagentWorkflowTests(unittest.TestCase):
    """Tests for subagent/swarm improvements (A.2 running guard, B.1 wf/pa, C rules)."""

    def test_add_step_parent_agent_and_atomic_agent_cap(self) -> None:
        store = WorkflowStore(max_agents_per_workflow=3)
        wf_id, _ = store.init_workflow("Hierarchy WF", ["Plan"])

        step2 = store.add_step(
            wf_id,
            "Delegate leaf work",
            agent_name="Leaf Worker",
            parent_agent="Lead Agent",
        )
        self.assertEqual(step2["id"], 2)
        state = store.get_workflow_state(wf_id)
        self.assertIsNotNone(state)
        self.assertEqual(state["agents"]["Leaf Worker"]["parent"], "Lead Agent")
        self.assertIsNone(state["agents"]["Lead Agent"]["parent"])

        # Adding a 4th distinct agent must raise before mutating steps.
        with self.assertRaises(ValueError):
            store.add_step(wf_id, "Overflow step", agent_name="Extra Agent", parent_agent="Lead Agent")

        after_fail = store.get_workflow_state(wf_id)
        self.assertIsNotNone(after_fail)
        self.assertEqual(len(after_fail["steps"]), 2)
        self.assertNotIn("Extra Agent", after_fail["agents"])

    def test_report_file_activity_only_promotes_pending_when_workflow_running(self) -> None:
        store = WorkflowStore()
        wf_id, _ = store.init_workflow("Activity Guard", ["Run"])

        store.report_file_activity(wf_id, "ActiveWorker", "read", "src/a.py", parent_agent="Main Agent")
        running_state = store.get_workflow_state(wf_id)
        self.assertIsNotNone(running_state)
        self.assertEqual(running_state["agents"]["ActiveWorker"]["status"], "running")

        store.finish_workflow(wf_id, status="done")
        store.report_file_activity(wf_id, "LateWorker", "read", "src/b.py", parent_agent="Main Agent")
        finished_state = store.get_workflow_state(wf_id)
        self.assertIsNotNone(finished_state)
        self.assertEqual(finished_state["agents"]["LateWorker"]["status"], "pending")

    def test_mcp_mutation_tools_explicit_wf_and_add_step_pa(self) -> None:
        import agent_tracker_mcp as mcp_mod

        prev_runtime = mcp_mod.runtime
        prev_started = mcp_mod._runtime_started
        prev_wf_id = mcp_mod._current_workflow_id
        prev_announced = mcp_mod._url_announced
        test_rt = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=1.0)
        try:
            self.assertTrue(test_rt.start())
            mcp_mod.runtime = test_rt
            mcp_mod._runtime_started = True
            mcp_mod._current_workflow_id = None
            mcp_mod._url_announced = False

            wf1_out = mcp_mod.init_workflow("Coordinator WF", ["Coordinate"])
            wf1 = wf1_out.split()[1]
            wf2_out = mcp_mod.init_workflow("Secondary WF", ["Standby"])
            wf2 = wf2_out.split()[1]

            self.assertEqual(
                mcp_mod.add_step("Inspect worker", ag="Worker A", pa="Main Agent", wf=wf1),
                "ok #2",
            )
            self.assertEqual(
                mcp_mod.update_step(2, "running", d="Working isolated", ag="Worker A", pa="Main Agent", wf=wf1),
                "ok",
            )
            self.assertEqual(
                mcp_mod.report_file_activity("Worker A", "edit", "src/mod.py", d="Updated", pa="Main Agent", i=2, wf=wf1),
                "ok",
            )
            self.assertEqual(
                mcp_mod.log_event("Worker A synced", lv="info", ag="Worker A", wf=wf1),
                "ok",
            )

            wf1_state = json.loads(mcp_mod.get_workflow_state(wf=wf1))
            wf2_state = json.loads(mcp_mod.get_workflow_state(wf=wf2))

            self.assertEqual(len(wf1_state["steps"]), 2)
            self.assertEqual(wf1_state["steps"][1]["agent"], "Worker A")
            self.assertEqual(wf1_state["steps"][1]["status"], "running")
            self.assertEqual(wf1_state["agents"]["Worker A"]["parent"], "Main Agent")
            self.assertEqual(len(wf1_state["file_activities"]), 1)
            self.assertEqual(wf1_state["file_activities"][0]["file_path"], "src/mod.py")
            self.assertTrue(any(item["message"] == "Worker A synced" for item in wf1_state["logs"]))

            self.assertEqual(len(wf2_state["steps"]), 1)
            self.assertEqual(len(wf2_state["file_activities"]), 0)
            self.assertNotIn("Worker A", wf2_state["agents"])
        finally:
            test_rt.shutdown()
            mcp_mod.runtime = prev_runtime
            mcp_mod._runtime_started = prev_started
            mcp_mod._current_workflow_id = prev_wf_id
            mcp_mod._url_announced = prev_announced

    def test_rules_block_documents_swarm_wf_and_pa(self) -> None:
        self.assertIn("add_step(t, ag?, after?, pa?, wf?)", AGENT_TRACKER_RULES_BLOCK)
        self.assertIn("update_step(i, s, d?, ag?, f?, a?, pa?, wf?)", AGENT_TRACKER_RULES_BLOCK)
        self.assertIn("invoke_subagent", AGENT_TRACKER_RULES_BLOCK)
        self.assertIn("/swarm", AGENT_TRACKER_RULES_BLOCK)

    def test_mcp_instructions_and_strict_rules_block(self) -> None:
        import agent_tracker_mcp as mcp_mod

        self.assertTrue(mcp_mod.MCP_SERVER_INSTRUCTIONS)
        self.assertEqual(mcp_mod.mcp.instructions, mcp_mod.MCP_SERVER_INSTRUCTIONS)
        self.assertIn("init_workflow(t, st)", mcp_mod.MCP_SERVER_INSTRUCTIONS)
        self.assertIn("finish_workflow", mcp_mod.MCP_SERVER_INSTRUCTIONS)
        self.assertIn("MUST call `init_workflow(t, st, ag?)`", AGENT_TRACKER_RULES_BLOCK)
        self.assertIn("zero tool calls", AGENT_TRACKER_RULES_BLOCK)
        self.assertIn("set_agent_status", AGENT_TRACKER_RULES_BLOCK)
        self.assertIn("set_agent_status", mcp_mod.MCP_SERVER_INSTRUCTIONS)
        self.assertIn("do not silently disable tracking", AGENT_TRACKER_RULES_BLOCK)

    def test_set_agent_status_and_stepless_activity_isolation(self) -> None:
        import agent_tracker_mcp as mcp_mod

        store = WorkflowStore()
        wf_id, _ = store.init_workflow("Swarm Coord", ["Coordinate"], "Main Agent")
        store.update_step(wf_id, 1, "running", "Dispatching workers")

        created = store.set_agent_status(
            wf_id,
            agent_name="parser",
            status="running",
            parent_agent="Main Agent",
            detail="Scanning parser.py",
        )
        self.assertEqual(created["name"], "parser")
        self.assertEqual(created["parent"], "Main Agent")
        self.assertEqual(created["status"], "running")
        self.assertEqual(created["current_detail"], "Scanning parser.py")

        act = store.report_file_activity(
            wf_id,
            agent_name="parser",
            action="read",
            file_path="src/parser.py",
            detail="Checking AST",
            parent_agent="Main Agent",
        )
        # Stepless subagent activity must not attach to Main Agent's running step.
        self.assertIsNone(act["step_id"])

        updated = store.set_agent_status(
            wf_id,
            agent_name="parser",
            status="done",
            detail="Parser complete",
        )
        self.assertEqual(updated["status"], "done")
        self.assertEqual(updated["parent"], "Main Agent")
        self.assertEqual(updated["current_detail"], "Parser complete")

        # Main Agent's coordinating step remains running.
        state = store.get_workflow_state(wf_id)
        assert state is not None
        self.assertEqual(state["steps"][0]["status"], "running")
        self.assertEqual(state["agents"]["parser"]["status"], "done")

        with self.assertRaises(ValueError):
            store.set_agent_status(wf_id, "", "running")
        with self.assertRaises(ValueError):
            store.set_agent_status(wf_id, "parser", "invalid")

        # Test via MCP tool + RPC runtime targeting explicit wf.
        test_rt = TrackerRuntime(host="127.0.0.1", port=0)
        prev_runtime = mcp_mod.runtime
        prev_started = mcp_mod._runtime_started
        prev_wf_id = mcp_mod._current_workflow_id
        prev_announced = mcp_mod._url_announced
        try:
            test_rt.start()
            mcp_mod.runtime = test_rt
            mcp_mod._runtime_started = True
            mcp_mod._url_announced = True

            wf_out = mcp_mod.init_workflow("Coordinator", ["Dispatch"])
            coord_wf = wf_out.split()[1]
            self.assertEqual(
                mcp_mod.set_agent_status(ag="verifier", s="running", pa="Main Agent", d="Checking diff", wf=coord_wf),
                "ok",
            )
            self.assertEqual(mcp_mod.set_agent_status(ag="", s="running", wf=coord_wf), "err: ag empty")
            self.assertTrue(
                mcp_mod.set_agent_status(ag="verifier", s="bogus", wf=coord_wf).startswith("err: s must be one of")
            )
            self.assertEqual(
                mcp_mod.set_agent_status(ag="verifier", s="done", d="All tests pass", wf=coord_wf),
                "ok",
            )
            coord_state = test_rt.call("get_workflow_state", {"wf": coord_wf})
            self.assertEqual(coord_state["agents"]["verifier"]["parent"], "Main Agent")
            self.assertEqual(coord_state["agents"]["verifier"]["status"], "done")
            self.assertEqual(coord_state["agents"]["verifier"]["current_detail"], "All tests pass")
        finally:
            test_rt.shutdown()
            mcp_mod.runtime = prev_runtime
            mcp_mod._runtime_started = prev_started
            mcp_mod._current_workflow_id = prev_wf_id
            mcp_mod._url_announced = prev_announced

    def test_dashboard_stepless_subagent_activity_not_attached_to_main_step(self) -> None:
        html = (Path(__file__).resolve().parent.parent / "src" / "agent_tracker_mcp" / "static" / "dashboard.html").read_text(encoding="utf-8")
        self.assertNotIn("const anyRunning = rawSteps.find(s => s.status === 'running');", html)
        self.assertNotIn("const chosen = runningOwned || anyRunning || lastOwned || rawSteps[0];", html)

    def test_build_server_entry_resolves_uv_on_darwin(self) -> None:
        with mock.patch("agent_tracker_mcp.installer.platform.system", return_value="Darwin"):
            with mock.patch(
                "agent_tracker_mcp.installer.shutil.which",
                return_value="/opt/homebrew/bin/uv",
            ):
                entry = build_server_entry(local=False)
        self.assertEqual(entry["command"], "/opt/homebrew/bin/uv")

        with mock.patch("agent_tracker_mcp.installer.platform.system", return_value="Darwin"):
            with mock.patch("agent_tracker_mcp.installer.shutil.which", return_value=None):
                with mock.patch("pathlib.Path.is_file", return_value=False):
                    entry_fallback = build_server_entry(local=False)
        self.assertEqual(entry_fallback["command"], "uv")

        with mock.patch("agent_tracker_mcp.installer.platform.system", return_value="Linux"):
            with mock.patch(
                "agent_tracker_mcp.installer.shutil.which",
                return_value="/usr/local/bin/uv",
            ):
                entry_linux = build_server_entry(local=False)
        self.assertEqual(entry_linux["command"], "uv")

    def test_update_check_ttl_refresh_cooldown_and_error_diagnostics(self) -> None:
        self.assertEqual(TrackerRuntime._classify_update_error(TimeoutError("slow")), "timeout")
        self.assertEqual(TrackerRuntime._classify_update_error(socket.timeout("slow")), "timeout")
        self.assertEqual(TrackerRuntime._classify_update_error(ssl.SSLError("cert")), "ssl_error")
        self.assertEqual(
            TrackerRuntime._classify_update_error(urllib.error.URLError(ssl.SSLError("cert"))),
            "ssl_error",
        )
        self.assertEqual(
            TrackerRuntime._classify_update_error(urllib.error.URLError(TimeoutError("slow"))),
            "timeout",
        )
        http_err = urllib.error.HTTPError("https://example.com", 403, "Forbidden", None, None)  # type: ignore[arg-type]
        try:
            self.assertEqual(TrackerRuntime._classify_update_error(http_err), "http_403")
        finally:
            http_err.close()
        self.assertEqual(TrackerRuntime._classify_update_error(ValueError("bad json")), "invalid_response")
        self.assertEqual(TrackerRuntime._classify_update_error(urllib.error.URLError("offline")), "network_error")

        rt = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=1.0)
        rt._get_local_commit_sha = lambda: ""  # type: ignore[method-assign]
        no_sha = rt.check_for_updates()
        self.assertTrue(no_sha["checked"])
        self.assertFalse(no_sha["checking"])
        self.assertFalse(no_sha["update_available"])
        self.assertEqual(no_sha["error"], "no_local_sha")
        self.assertRegex(no_sha["checked_at"], r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")

        rt._get_local_commit_sha = lambda: "1111111aaaaaaa"  # type: ignore[method-assign]
        rt._fetch_remote_commit_sha = lambda url="", timeout=6.0: "2222222bbbbbbb"  # type: ignore[method-assign]
        ok_status = rt.check_for_updates()
        self.assertTrue(ok_status["update_available"])
        self.assertEqual(ok_status["remote_sha"], "2222222")
        self.assertEqual(ok_status["error"], "")

        # Transient error preserves last known valid remote_sha / update_available.
        def _boom() -> str:
            raise TimeoutError("timed out")

        rt._fetch_remote_commit_sha = _boom  # type: ignore[method-assign]
        err_status = rt.check_for_updates()
        self.assertEqual(err_status["error"], "timeout")
        self.assertEqual(err_status["remote_sha"], "2222222")
        self.assertTrue(err_status["update_available"])

        # TTL and refresh cooldown checks.
        with rt._update_lock:
            base = 1000.0
            rt._update_in_flight = False
            rt._update_last_attempt_mono = base
            rt._update_status["error"] = ""
            self.assertFalse(rt._should_trigger_update_check_unlocked(base + UPDATE_CHECK_TTL_SECONDS - 1))
            self.assertTrue(rt._should_trigger_update_check_unlocked(base + UPDATE_CHECK_TTL_SECONDS))
            self.assertFalse(rt._should_trigger_update_check_unlocked(base + UPDATE_REFRESH_COOLDOWN_SECONDS - 1, force_refresh=True))
            self.assertTrue(rt._should_trigger_update_check_unlocked(base + UPDATE_REFRESH_COOLDOWN_SECONDS, force_refresh=True))

            rt._update_status["error"] = "timeout"
            self.assertFalse(rt._should_trigger_update_check_unlocked(base + UPDATE_CHECK_ERROR_TTL_SECONDS - 1))
            self.assertTrue(rt._should_trigger_update_check_unlocked(base + UPDATE_CHECK_ERROR_TTL_SECONDS))

            rt._update_in_flight = True
            self.assertFalse(rt._should_trigger_update_check_unlocked(base + UPDATE_CHECK_TTL_SECONDS + 100, force_refresh=True))

        # SKIP_UPDATE_CHECK blocks even forced refresh.
        with mock.patch.dict(os.environ, {"AGENT_TRACKER_SKIP_UPDATE_CHECK": "1"}, clear=False):
            self.assertFalse(rt._start_update_check(force_refresh=True))

        # HTTP ?refresh=1 triggers a background re-check once cooldown elapses.
        calls = {"count": 0}
        started_evt = threading.Event()
        release_evt = threading.Event()

        def _fake_remote() -> str:
            calls["count"] += 1
            started_evt.set()
            release_evt.wait(timeout=3.0)
            return "3333333ccccccc"

        hub = TrackerRuntime(host="127.0.0.1", port=0, sse_heartbeat=1.0)
        hub._get_local_commit_sha = lambda: "1111111aaaaaaa"  # type: ignore[method-assign]
        hub._fetch_remote_commit_sha = _fake_remote  # type: ignore[method-assign]
        try:
            with mock.patch.dict(os.environ, {"AGENT_TRACKER_SKIP_UPDATE_CHECK": "1"}, clear=False):
                self.assertTrue(hub.start())
            with hub._update_lock:
                hub._update_last_attempt_mono = time.monotonic() - (UPDATE_REFRESH_COOLDOWN_SECONDS + 1.0)
                hub._update_in_flight = False
            with urllib.request.urlopen(f"{hub._internal_url}/api/update-status?refresh=1", timeout=3.0) as resp:
                self.assertEqual(resp.status, 200)
                payload = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(payload["checking"])
            self.assertTrue(started_evt.wait(timeout=3.0))
            release_evt.set()
            # Wait briefly for worker to release lock and update status.
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                cur = hub.get_update_status()
                if not cur["checking"] and cur["remote_sha"] == "3333333":
                    break
                time.sleep(0.02)
            final = hub.get_update_status()
            self.assertEqual(calls["count"], 1)
            self.assertEqual(final["remote_sha"], "3333333")
            self.assertTrue(final["update_available"])
            self.assertEqual(final["error"], "")
        finally:
            release_evt.set()
            hub.shutdown()

    def test_dashboard_update_check_retry_and_popover_copy(self) -> None:
        html = (
            Path(__file__).resolve().parent.parent
            / "src"
            / "agent_tracker_mcp"
            / "static"
            / "dashboard.html"
        ).read_text(encoding="utf-8")
        self.assertIn("if (!info || !info.checked || info.checking)", html)
        self.assertIn("scheduleUpdateRetry(retries);", html)
        self.assertIn("visibilitychange", html)
        self.assertIn("đóng các cửa sổ IDE/tiến trình cũ đang giữ port 8765 nếu có", html)

    def test_dashboard_smooth_follow_overview_zoom(self) -> None:
        html = (
            Path(__file__).resolve().parent.parent
            / "src"
            / "agent_tracker_mcp"
            / "static"
            / "dashboard.html"
        ).read_text(encoding="utf-8")
        self.assertIn("const FOLLOW_OVERVIEW_DELAY_MS = 400;", html)
        self.assertIn("const FOLLOW_OVERVIEW_ZOOM_DURATION_MS = 900;", html)
        self.assertIn("const FOLLOW_OVERVIEW_EASE =", html)
        self.assertIn("function clearFollowOverviewTimer()", html)
        self.assertIn("function solveCubicBezierY(pts, progress)", html)
        self.assertIn("function animateCameraOverviewTo(", html)
        self.assertIn("cameraTween.active", html)
        self.assertIn("delayMs: FOLLOW_OVERVIEW_DELAY_MS", html)
        self.assertIn("slowOverview: true", html)
        # Re-enabling Follow manually or after idle must skip the 400ms wait.
        self.assertIn("syncFollowCamera({ animate: true, force: true, delayMs: 0, slowOverview: true });", html)
        # Log-space zoom interpolation keeps zoom speed perceptually uniform.
        self.assertIn("Math.log(cameraTween.targetZoom) - Math.log(cameraTween.startZoom)", html)


if __name__ == "__main__":
    unittest.main()
