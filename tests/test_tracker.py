"""Unit and integration tests for WorkflowStore and TrackerRuntime."""

from __future__ import annotations

import io
import json
import os
import tempfile
import time
import unittest
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from agent_tracker_mcp.installer import (
    AGENT_TRACKER_RULES_BLOCK,
    RULES_END_MARKER,
    RULES_START_MARKER,
    build_server_entry,
    install_gemini_rules,
    install_to_config,
    install_ui_launcher,
    main as installer_main,
)
from agent_tracker_mcp.server import TrackerRuntime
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
        wf_id, _ = store.init_workflow("Auto Advance", ["Step 1", "Step 2", "Step 3"], "Main Agent")

        store.update_step(wf_id, 1, "running", "Working on 1", agent_name="WorkerA")
        act_auto = store.report_file_activity(wf_id, "WorkerA", "research", "OAuth2 PKCE", "Checking spec")
        self.assertEqual(act_auto["step_id"], 1)
        act_explicit = store.report_file_activity(wf_id, "WorkerA", "read", "spec.md", step_index=3)
        self.assertEqual(act_explicit["step_id"], 3)
        time.sleep(0.01)
        # Advancing to step 2 running must auto-complete step 1 and mark WorkerA done.
        store.update_step(wf_id, 2, "running", "Working on 2", agent_name="WorkerB")

        state = store.get_workflow_state(wf_id)
        self.assertIsNotNone(state)
        self.assertEqual(state["steps"][0]["status"], "done")
        self.assertIsNotNone(state["steps"][0]["duration_sec"])
        self.assertEqual(state["steps"][1]["status"], "running")
        self.assertEqual(state["agents"]["WorkerA"]["status"], "done")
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


if __name__ == "__main__":
    unittest.main()
