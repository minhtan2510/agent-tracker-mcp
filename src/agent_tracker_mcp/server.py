"""Hub/Client HTTP + SSE server runtime for the Agent Tracker dashboard."""

from __future__ import annotations

import copy
import http.client
import json
import os
import queue
import socket
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
import webbrowser
from collections import OrderedDict
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import metadata
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from agent_tracker_mcp.state import DEFAULT_AGENT_NAME, WorkflowStore

DEFAULT_HOST = "127.0.0.1"
DEFAULT_DISPLAY_HOST = "agent-tracker.localhost"
DEFAULT_PORT = 8765
DEFAULT_SSE_HEARTBEAT = 15.0
MAX_POST_BODY_BYTES = 2 * 1024 * 1024
MAX_SSE_CLIENTS = 32
_MAX_IDEMPOTENCY_CACHE = 256
GITHUB_COMMIT_API = "https://api.github.com/repos/minhtan2510/agent-tracker-mcp/commits/main"
UPDATE_COMMAND = "uv cache clean --force agent-tracker-mcp"
UPDATE_CHECK_TTL_SECONDS = 600.0
UPDATE_CHECK_ERROR_TTL_SECONDS = 60.0
UPDATE_REFRESH_COOLDOWN_SECONDS = 15.0
UPDATE_CHECK_TIMEOUT_SECONDS = 6.0

_STATIC_DIR = Path(__file__).resolve().parent / "static"
_DASHBOARD_PATH = _STATIC_DIR / "dashboard.html"

_MUTATING_ACTIONS = {
    "init_workflow",
    "update_step",
    "add_step",
    "log_event",
    "report_file_activity",
    "set_agent_status",
    "finish_workflow",
}


def _parse_port(raw_port: Any, default: int = DEFAULT_PORT) -> int:
    """Parse and validate a TCP port within 0..65535, falling back to default."""
    if isinstance(raw_port, bool):
        return default
    try:
        port = int(str(raw_port).strip())
    except (TypeError, ValueError):
        return default
    return port if 0 <= port <= 65535 else default


def get_config_from_env() -> tuple[str, int, float]:
    """Read host, port, and SSE heartbeat interval from environment variables."""
    host = os.environ.get("AGENT_TRACKER_HOST", DEFAULT_HOST).strip() or DEFAULT_HOST
    port = _parse_port(os.environ.get("AGENT_TRACKER_PORT", str(DEFAULT_PORT)), DEFAULT_PORT)

    raw_hb = os.environ.get("AGENT_TRACKER_SSE_HEARTBEAT", str(DEFAULT_SSE_HEARTBEAT)).strip()
    try:
        heartbeat = max(1.0, float(raw_hb))
    except ValueError:
        heartbeat = DEFAULT_SSE_HEARTBEAT

    return host, port, heartbeat


def resolve_dashboard_urls() -> tuple[str, str]:
    """Return (friendly_url, fallback_url) based on environment configuration."""
    display_host = os.environ.get("AGENT_TRACKER_DISPLAY_HOST", "").strip() or DEFAULT_DISPLAY_HOST
    port = _parse_port(os.environ.get("AGENT_TRACKER_PORT", str(DEFAULT_PORT)), DEFAULT_PORT)
    return f"http://{display_host}:{port}", f"http://127.0.0.1:{port}"


def get_dashboard_url() -> str:
    """Return the configured user-facing dashboard URL."""
    return resolve_dashboard_urls()[0]


class _ReusableThreadingHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer configured for fast POSIX restart and exclusive Windows bind."""

    allow_reuse_address = os.name != "nt"
    daemon_threads = True

    def server_bind(self) -> None:
        """Enforce exclusive address binding on Windows to prevent dual-Hub split-brain."""
        if os.name == "nt":
            self.allow_reuse_address = False
            exclusive_opt = getattr(socket, "SO_EXCLUSIVEADDRUSE", None)
            if exclusive_opt is not None:
                self.socket.setsockopt(socket.SOL_SOCKET, exclusive_opt, 1)
        super().server_bind()

    def handle_error(self, request: Any, client_address: Any) -> None:
        """Suppress noisy socket tracebacks when clients disconnect abruptly."""
        _, exc, _ = sys.exc_info()
        if isinstance(exc, (BrokenPipeError, ConnectionResetError, TimeoutError)):
            return
        super().handle_error(request, client_address)


class TrackerRuntime:
    """Manages Hub HTTP/SSE server lifecycle and automatic Client RPC fallback."""

    def __init__(
        self,
        host: str | None = None,
        port: int | None = None,
        sse_heartbeat: float | None = None,
        store: WorkflowStore | None = None,
    ) -> None:
        env_host, env_port, env_hb = get_config_from_env()
        self.host = host if host is not None else env_host
        if port is not None:
            if isinstance(port, bool) or not isinstance(port, int) or not (0 <= port <= 65535):
                raise ValueError("port must be an integer between 0 and 65535.")
            self.port = port
        else:
            self.port = env_port
        self.sse_heartbeat = sse_heartbeat if sse_heartbeat is not None else env_hb

        env_display = os.environ.get("AGENT_TRACKER_DISPLAY_HOST", "").strip()
        self.display_host = env_display or (
            DEFAULT_DISPLAY_HOST
            if self.host in ("127.0.0.1", "localhost", "0.0.0.0", "::")
            else self.host
        )

        self.store = store if store is not None else WorkflowStore()
        self.session_id = f"sess-{uuid.uuid4().hex[:8]}"
        self._lifecycle_lock = threading.Lock()
        self._clients_lock = threading.Lock()
        self._broadcast_lock = threading.Lock()
        self._update_lock = threading.Lock()
        self._idempotency_lock = threading.Lock()
        self._rpc_idempotency_cache: OrderedDict[str, tuple[str, Any]] = OrderedDict()
        self._rpc_lock = threading.Lock()
        self._rpc_conn: http.client.HTTPConnection | None = None
        self._sse_clients: list[queue.Queue[str | None]] = []
        self._stop_event = threading.Event()

        self._server: _ReusableThreadingHTTPServer | None = None
        self._server_thread: threading.Thread | None = None
        self._is_hub = False
        self._update_in_flight = False
        self._update_last_attempt_mono: float | None = None
        self._update_status: dict[str, Any] = {
            "checked": False,
            "checking": False,
            "checked_at": "",
            "update_available": False,
            "local_sha": "",
            "remote_sha": "",
            "error": "",
            "update_cmd": UPDATE_COMMAND,
        }

    @property
    def is_hub(self) -> bool:
        """Return True if this runtime owns the local HTTP/SSE Hub server."""
        return self._is_hub

    @property
    def _internal_url(self) -> str:
        """Return the direct loopback URL used for internal Hub/Client RPC."""
        return f"http://{self.host}:{self.port}"

    @property
    def dashboard_url(self) -> str:
        """Return the friendly HTTP URL of the dashboard."""
        return f"http://{self.display_host}:{self.port}"

    def _load_dashboard_html(self) -> bytes:
        """Load the dashboard HTML from disk."""
        if _DASHBOARD_PATH.is_file():
            return _DASHBOARD_PATH.read_bytes()
        return b"<html><body><h1>Dashboard template missing.</h1></body></html>"

    @staticmethod
    def _get_local_commit_sha() -> str:
        """Return installed VCS commit SHA from package metadata when installed from Git."""
        try:
            dist = metadata.distribution("agent-tracker-mcp")
            raw = dist.read_text("direct_url.json")
            if not raw:
                return ""
            info = json.loads(raw)
            vcs_info = info.get("vcs_info") or {}
            return str(vcs_info.get("commit_id") or "").strip()
        except Exception:
            return ""

    @staticmethod
    def _skip_update_check() -> bool:
        """Return True when update checks are disabled via environment variable."""
        return os.environ.get("AGENT_TRACKER_SKIP_UPDATE_CHECK", "").strip().lower() in ("1", "true", "yes")

    @staticmethod
    def _format_utc_iso(ts: float | None = None) -> str:
        """Format a Unix timestamp as compact ISO-8601 UTC string."""
        epoch = time.time() if ts is None else ts
        return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    @staticmethod
    def _classify_update_error(exc: BaseException) -> str:
        """Map an update-check exception to a short diagnostic error code."""
        if isinstance(exc, urllib.error.HTTPError):
            return f"http_{exc.code}"
        if isinstance(exc, ssl.SSLError):
            return "ssl_error"
        if isinstance(exc, (TimeoutError, socket.timeout)):
            return "timeout"
        if isinstance(exc, urllib.error.URLError):
            reason = exc.reason
            if isinstance(reason, ssl.SSLError):
                return "ssl_error"
            if isinstance(reason, (TimeoutError, socket.timeout)):
                return "timeout"
            return "network_error"
        if isinstance(exc, (json.JSONDecodeError, UnicodeDecodeError, ValueError)):
            return "invalid_response"
        return "network_error"

    @staticmethod
    def _fetch_remote_commit_sha(
        url: str = GITHUB_COMMIT_API,
        timeout: float = UPDATE_CHECK_TIMEOUT_SECONDS,
    ) -> str:
        """Fetch the latest commit SHA on main from GitHub API."""
        req = urllib.request.Request(
            url,
            headers={
                "User-Agent": "agent-tracker-mcp",
                "Accept": "application/vnd.github+json",
            },
            method="GET",
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Unexpected GitHub API payload.")
        sha = str(data.get("sha") or "").strip()
        if not sha:
            raise ValueError("Missing commit sha in GitHub API payload.")
        return sha

    def check_for_updates(self) -> dict[str, Any]:
        """Compare installed Git commit SHA with GitHub main and cache status."""
        local_sha = self._get_local_commit_sha()
        short_local = local_sha[:7] if local_sha else ""
        remote_sha = ""
        error_code = ""
        if not local_sha:
            error_code = "no_local_sha"
        else:
            try:
                remote_sha = self._fetch_remote_commit_sha()
            except Exception as exc:
                remote_sha = ""
                error_code = self._classify_update_error(exc)

        checked_at = self._format_utc_iso()
        now_mono = time.monotonic()
        with self._update_lock:
            prev = self._update_status
            if not local_sha:
                short_remote = ""
                update_available = False
            elif not error_code:
                short_remote = remote_sha[:7] if remote_sha else ""
                update_available = bool(short_local and short_remote and short_local != short_remote)
            elif prev.get("local_sha") == short_local and prev.get("remote_sha"):
                # Keep the last known valid remote SHA during transient network failures.
                short_remote = str(prev["remote_sha"])
                update_available = bool(prev.get("update_available", False))
            else:
                short_remote = ""
                update_available = False

            status = {
                "checked": True,
                "checking": False,
                "checked_at": checked_at,
                "update_available": update_available,
                "local_sha": short_local,
                "remote_sha": short_remote,
                "error": error_code,
                "update_cmd": UPDATE_COMMAND,
            }
            self._update_status = status
            self._update_last_attempt_mono = now_mono
            self._update_in_flight = False
            return dict(status)

    def _run_update_check_worker(self) -> None:
        """Background worker wrapper ensuring _update_in_flight is always cleared."""
        try:
            self.check_for_updates()
        finally:
            with self._update_lock:
                self._update_in_flight = False
                self._update_status["checking"] = False

    def _should_trigger_update_check_unlocked(
        self,
        now_mono: float,
        *,
        force_refresh: bool = False,
    ) -> bool:
        """Return True if a background update check should start (caller holds _update_lock)."""
        if self._update_in_flight:
            return False
        if self._update_last_attempt_mono is None:
            return True
        elapsed = now_mono - self._update_last_attempt_mono
        if force_refresh:
            return elapsed >= UPDATE_REFRESH_COOLDOWN_SECONDS
        ttl = UPDATE_CHECK_ERROR_TTL_SECONDS if self._update_status.get("error") else UPDATE_CHECK_TTL_SECONDS
        return elapsed >= ttl

    def get_update_status(
        self,
        *,
        trigger_check: bool = False,
        force_refresh: bool = False,
    ) -> dict[str, Any]:
        """Return cached update status, optionally triggering a background TTL re-check."""
        if trigger_check:
            self._start_update_check(force_refresh=force_refresh)
        with self._update_lock:
            return dict(self._update_status)

    def _start_update_check(self, *, force_refresh: bool = False) -> bool:
        """Start a single-flight background GitHub check when due or forced."""
        if self._skip_update_check():
            with self._update_lock:
                self._update_status["checked"] = True
                self._update_status["checking"] = False
            return False
        with self._update_lock:
            if not self._should_trigger_update_check_unlocked(
                time.monotonic(),
                force_refresh=force_refresh,
            ):
                return False
            self._update_in_flight = True
            self._update_status["checking"] = True
        threading.Thread(
            target=self._run_update_check_worker,
            name="agent-tracker-update-check",
            daemon=True,
        ).start()
        return True

    @staticmethod
    def _enqueue_sse_payload(clients: list[queue.Queue[str | None]], payload: str) -> None:
        """Push one serialized SSE frame into connected client queues in FIFO order."""
        for client_q in clients:
            try:
                client_q.put_nowait(payload)
            except queue.Full:
                # Drop oldest buffered frame so slow tabs stay near real-time.
                try:
                    client_q.get_nowait()
                    client_q.put_nowait(payload)
                except (queue.Empty, queue.Full):
                    pass

    def _allowed_hosts(self) -> set[str]:
        """Return lowercase hostnames permitted in POST Host/Origin security checks."""
        hosts = {"127.0.0.1", "localhost", "::1", self.display_host.lower()}
        host_lower = self.host.lower()
        if host_lower and host_lower != "0.0.0.0":
            hosts.add(host_lower)
        return hosts

    def _is_allowed_host_header(self, raw_host: str) -> bool:
        """Validate an HTTP Host header against local loopback/display hosts and Hub port."""
        if not raw_host or "/" in raw_host or "@" in raw_host:
            return False
        try:
            parsed = urlsplit(f"http://{raw_host}")
            hostname = parsed.hostname
            port = parsed.port
        except ValueError:
            return False
        if not hostname or hostname.lower() not in self._allowed_hosts():
            return False
        if port is not None and port != self.port:
            return False
        return True

    def _is_allowed_origin_header(self, raw_origin: str) -> bool:
        """Validate a browser Origin header against local dashboard origins and Hub port."""
        if not raw_origin or raw_origin.lower() == "null":
            return False
        try:
            parsed = urlsplit(raw_origin)
            hostname = parsed.hostname
            port = parsed.port
        except ValueError:
            return False
        if parsed.scheme not in ("http", "https") or not hostname:
            return False
        if hostname.lower() not in self._allowed_hosts():
            return False
        expected_default = 443 if parsed.scheme == "https" else 80
        effective_port = port if port is not None else expected_default
        return effective_port == self.port

    def broadcast_state(self, workflow_id: str | None = None, *, delta: bool = False) -> None:
        """Serialize and enqueue workflow state to SSE clients in strict order."""
        with self._broadcast_lock:
            with self._clients_lock:
                if not self._sse_clients:
                    return
                clients = list(self._sse_clients)
            payload = (
                self.store.get_workflow_delta_json(workflow_id)
                if delta
                else self.store.get_snapshot_json()
            )
            self._enqueue_sse_payload(clients, payload)

    @staticmethod
    def _pick(params: dict[str, Any], *keys: str, default: Any = None) -> Any:
        """Return the first present non-None value from candidate keys."""
        for key in keys:
            if key in params and params[key] is not None:
                return params[key]
        return default

    @staticmethod
    def _parse_int_param(value: Any, field_name: str, *, required: bool = False) -> int | None:
        """Validate and parse an optional/required integer parameter without bool coercion."""
        if value is None:
            if required:
                raise ValueError(f"Missing required integer parameter '{field_name}'.")
            return None
        if isinstance(value, bool) or not isinstance(value, (int, str)):
            raise ValueError(f"Parameter '{field_name}' must be an integer.")
        try:
            return int(value)
        except ValueError as exc:
            raise ValueError(f"Parameter '{field_name}' must be an integer.") from exc

    def _close_rpc_conn_unlocked(self) -> None:
        """Close and clear the cached persistent HTTP connection (caller holds _rpc_lock)."""
        if self._rpc_conn is not None:
            self._rpc_conn.close()
            self._rpc_conn = None

    def _dispatch_rpc_idempotent(
        self,
        action: str,
        params: dict[str, Any],
        request_id: str | None = None,
    ) -> Any:
        """Execute an RPC action locally, deduplicating retries with the same request_id."""
        if request_id:
            with self._idempotency_lock:
                cached = self._rpc_idempotency_cache.get(request_id)
                if cached is not None and cached[0] == action:
                    self._rpc_idempotency_cache.move_to_end(request_id)
                    return copy.deepcopy(cached[1])
        result = self._dispatch_local(action, params)
        if request_id:
            with self._idempotency_lock:
                self._rpc_idempotency_cache[request_id] = (action, copy.deepcopy(result))
                self._rpc_idempotency_cache.move_to_end(request_id)
                while len(self._rpc_idempotency_cache) > _MAX_IDEMPOTENCY_CACHE:
                    self._rpc_idempotency_cache.popitem(last=False)
        return result

    def _dispatch_local(self, action: str, params: dict[str, Any]) -> Any:
        """Execute a store action locally and broadcast SSE updates when mutated."""
        pick = self._pick
        if action == "init_workflow":
            wf_id, summary = self.store.init_workflow(
                task_title=pick(params, "task_title", "t"),
                step_titles=pick(params, "step_titles", "st"),
                default_agent=pick(params, "default_agent", "ag", default=DEFAULT_AGENT_NAME),
                workflow_id=pick(params, "workflow_id", "wf"),
                conversation_id=pick(params, "conversation_id", "cid", default=""),
                conversation_title=pick(params, "conversation_title", "ctitle", default=""),
                client_name=pick(params, "client_name", "cl", default=""),
                client_version=pick(params, "client_version", "cv", default=""),
            )
            result: Any = {"workflow_id": wf_id, "workflow": summary}
        elif action == "update_step":
            step_idx = self._parse_int_param(pick(params, "step_index", "i"), "step_index", required=True)
            assert step_idx is not None
            result = self.store.update_step(
                workflow_id=pick(params, "workflow_id", "wf"),
                step_index=step_idx,
                status=pick(params, "status", "s"),
                detail=pick(params, "detail", "d", default=""),
                agent_name=pick(params, "agent_name", "ag", default=""),
                parent_agent=pick(params, "parent_agent", "pa", default=""),
                active_file=pick(params, "active_file", "f", default=""),
                file_action=pick(params, "file_action", "a", default=""),
            )
        elif action == "report_file_activity":
            step_idx = self._parse_int_param(pick(params, "step_index", "i"), "step_index", required=False)
            result = self.store.report_file_activity(
                workflow_id=pick(params, "workflow_id", "wf"),
                agent_name=pick(params, "agent_name", "ag", default=""),
                action=pick(params, "action", "a"),
                file_path=pick(params, "file_path", "f"),
                detail=pick(params, "detail", "d", default=""),
                parent_agent=pick(params, "parent_agent", "pa", default=""),
                step_index=step_idx,
            )
        elif action == "set_agent_status":
            result = self.store.set_agent_status(
                workflow_id=pick(params, "workflow_id", "wf"),
                agent_name=pick(params, "agent_name", "ag", default=""),
                status=pick(params, "status", "s"),
                parent_agent=pick(params, "parent_agent", "pa", default=""),
                detail=pick(params, "detail", "d", default=""),
            )
        elif action == "add_step":
            after_step = self._parse_int_param(pick(params, "after_step", "after"), "after_step", required=False)
            result = self.store.add_step(
                workflow_id=pick(params, "workflow_id", "wf"),
                title=pick(params, "title", "t"),
                agent_name=pick(params, "agent_name", "ag", default=""),
                after_step=after_step,
                parent_agent=pick(params, "parent_agent", "pa", default=""),
            )
        elif action == "log_event":
            result = self.store.log_event(
                workflow_id=pick(params, "workflow_id", "wf"),
                message=pick(params, "message", "m"),
                level=pick(params, "level", "lv", default="info"),
                agent_name=pick(params, "agent_name", "ag", default=""),
            )
        elif action == "finish_workflow":
            result = self.store.finish_workflow(
                workflow_id=pick(params, "workflow_id", "wf"),
                status=pick(params, "status", "s", default="done"),
                summary=pick(params, "summary", "d", default=""),
            )
        elif action == "get_workflow_state":
            result = self.store.get_workflow_state(
                workflow_id=pick(params, "workflow_id", "wf"),
                max_logs=params.get("max_logs"),
                max_activities=params.get("max_activities"),
                strip_internal_ts=bool(params.get("strip_internal_ts", False)),
            )
        elif action == "get_snapshot":
            result = self.store.get_snapshot()
        else:
            raise ValueError(f"Unknown action '{action}'.")

        if action in _MUTATING_ACTIONS:
            target_wf_id = (
                result["workflow_id"]
                if action == "init_workflow"
                else pick(params, "workflow_id", "wf")
            )
            self.broadcast_state(workflow_id=target_wf_id, delta=True)
        return result

    def _make_handler(self) -> type[BaseHTTPRequestHandler]:
        """Create an HTTP request handler bound to this TrackerRuntime instance."""
        runtime = self

        class DashboardHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            timeout = 10.0

            def log_message(self, format: str, *args: Any) -> None:
                # Suppress stdout/stderr HTTP logs so MCP stdio JSON-RPC stays clean.
                pass

            def _send_bytes(
                self,
                status_code: int,
                content_type: str,
                body: bytes,
                cache_control: str = "no-store",
            ) -> None:
                try:
                    self.send_response(status_code)
                    self.send_header("Content-Type", content_type)
                    self.send_header("Content-Length", str(len(body)))
                    self.send_header("Cache-Control", cache_control)
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    self.close_connection = True

            def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self._send_bytes(status_code, "application/json; charset=utf-8", body)

            def do_GET(self) -> None:
                path = self.path.split("?", 1)[0]
                if path == "/":
                    self._send_bytes(200, "text/html; charset=utf-8", runtime._load_dashboard_html())
                elif path == "/api/state":
                    body = runtime.store.get_snapshot_json().encode("utf-8")
                    self._send_bytes(200, "application/json; charset=utf-8", body)
                elif path == "/api/update-status":
                    qs = parse_qs(urlsplit(self.path).query)
                    force_refresh = qs.get("refresh", [""])[0].strip().lower() in ("1", "true", "yes")
                    self._send_json(
                        200,
                        runtime.get_update_status(trigger_check=True, force_refresh=force_refresh),
                    )
                elif path == "/events":
                    client_q: queue.Queue[str | None] = queue.Queue(maxsize=64)
                    initial = ""
                    at_capacity = False
                    with runtime._broadcast_lock:
                        with runtime._clients_lock:
                            if len(runtime._sse_clients) >= MAX_SSE_CLIENTS:
                                at_capacity = True
                            else:
                                runtime._sse_clients.append(client_q)
                                initial = runtime.store.get_snapshot_json()
                    if at_capacity:
                        self._send_json(503, {"ok": False, "error": "Too many SSE connections"})
                        return

                    try:
                        try:
                            self.connection.settimeout(max(30.0, float(runtime.sse_heartbeat) * 2.0))
                        except OSError:
                            pass
                        self.send_response(200)
                        self.send_header("Content-Type", "text/event-stream")
                        self.send_header("Cache-Control", "no-cache")
                        self.send_header("Connection", "keep-alive")
                        self.end_headers()
                        self.wfile.write(f"data: {initial}\n\n".encode("utf-8"))
                        self.wfile.flush()

                        while not runtime._stop_event.is_set():
                            try:
                                data = client_q.get(timeout=runtime.sse_heartbeat)
                                if data is None:
                                    break
                                self.wfile.write(f"data: {data}\n\n".encode("utf-8"))
                                self.wfile.flush()
                            except queue.Empty:
                                if runtime._stop_event.is_set():
                                    break
                                self.wfile.write(b": ping\n\n")
                                self.wfile.flush()
                    except (BrokenPipeError, ConnectionResetError, OSError):
                        pass
                    finally:
                        self.close_connection = True
                        with runtime._clients_lock:
                            if client_q in runtime._sse_clients:
                                runtime._sse_clients.remove(client_q)
                else:
                    self._send_json(404, {"ok": False, "error": "Not found"})

            def do_POST(self) -> None:
                path = self.path.split("?", 1)[0]
                if path not in ("/api/rpc", "/api/activity"):
                    self._send_json(404, {"ok": False, "error": "Not found"})
                    return

                raw_host = (self.headers.get("Host") or "").strip()
                if not runtime._is_allowed_host_header(raw_host):
                    self._send_json(403, {"ok": False, "error": "Forbidden Host header"})
                    return

                sec_fetch_site = (self.headers.get("Sec-Fetch-Site") or "").strip().lower()
                if sec_fetch_site == "cross-site":
                    self._send_json(403, {"ok": False, "error": "Forbidden cross-site request"})
                    return

                raw_origin = self.headers.get("Origin")
                if raw_origin is not None and not runtime._is_allowed_origin_header(raw_origin.strip()):
                    self._send_json(403, {"ok": False, "error": "Forbidden Origin header"})
                    return

                raw_ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
                if raw_ctype != "application/json":
                    self._send_json(415, {"ok": False, "error": "Content-Type must be application/json"})
                    return

                try:
                    content_length = int(self.headers.get("Content-Length", "0"))
                except ValueError:
                    self._send_json(400, {"ok": False, "error": "Invalid Content-Length"})
                    return
                if content_length < 0:
                    self._send_json(400, {"ok": False, "error": "Invalid Content-Length"})
                    return
                if content_length > MAX_POST_BODY_BYTES:
                    self._send_json(413, {"ok": False, "error": "Request body too large"})
                    return

                raw_body = self.rfile.read(content_length)
                try:
                    req = json.loads(raw_body.decode("utf-8"))
                    if not isinstance(req, dict):
                        raise ValueError("JSON body must be an object")
                    if path == "/api/rpc":
                        action = req["action"]
                        if not isinstance(action, str) or not action:
                            raise ValueError("action must be a non-empty string")
                        params = req.get("params") or {}
                        if not isinstance(params, dict):
                            raise ValueError("params must be an object")
                        raw_req_id = req.get("request_id")
                        if raw_req_id is not None and (not isinstance(raw_req_id, str) or len(raw_req_id) > 128):
                            raise ValueError("request_id must be a string <= 128 chars")
                        request_id = raw_req_id
                    else:
                        action = "report_file_activity"
                        params = req
                        request_id = None
                except (UnicodeDecodeError, json.JSONDecodeError, KeyError, ValueError) as exc:
                    self._send_json(400, {"ok": False, "error": f"Bad request payload: {exc}"})
                    return

                try:
                    result = runtime._dispatch_rpc_idempotent(action, params, request_id=request_id)
                except (KeyError, IndexError, ValueError) as exc:
                    self._send_json(400, {"ok": False, "error": str(exc)})
                    return
                except Exception as exc:  # pragma: no cover - defensive guard
                    self._send_json(500, {"ok": False, "error": f"Internal error: {exc}"})
                    return

                self._send_json(200, {"ok": True, "result": result})

        return DashboardHandler

    def start(self) -> bool:
        """Try to start the local Hub server; return True if Hub, False if Client mode."""
        with self._lifecycle_lock:
            if self._is_hub and self._server is not None:
                return True

            self._stop_event.clear()
            try:
                server = _ReusableThreadingHTTPServer((self.host, self.port), self._make_handler())
            except OSError:
                self._server = None
                self._server_thread = None
                self._is_hub = False
                return False

            # Update port in case caller passed port=0 for ephemeral port assignment.
            self.port = int(server.server_address[1])
            self._server = server
            self._is_hub = True
            with self._rpc_lock:
                self._close_rpc_conn_unlocked()
            self._server_thread = threading.Thread(
                target=server.serve_forever,
                name="agent-tracker-hub",
                daemon=True,
            )
            self._server_thread.start()
            self._start_update_check()
            if os.environ.get("AGENT_TRACKER_OPEN_BROWSER", "").strip().lower() in ("1", "true", "yes"):
                threading.Thread(
                    target=webbrowser.open,
                    args=(self.dashboard_url,),
                    name="agent-tracker-browser",
                    daemon=True,
                ).start()
            return True

    def shutdown(self) -> None:
        """Stop the Hub server and close all active SSE connections."""
        with self._lifecycle_lock:
            self._stop_event.set()
            with self._rpc_lock:
                self._close_rpc_conn_unlocked()
            with self._clients_lock:
                for client_q in self._sse_clients:
                    try:
                        client_q.put_nowait(None)
                    except queue.Full:
                        try:
                            client_q.get_nowait()
                            client_q.put_nowait(None)
                        except (queue.Empty, queue.Full):
                            pass
                self._sse_clients.clear()
            if self._server is not None:
                self._server.shutdown()
                self._server.server_close()
                self._server = None
            if self._server_thread is not None:
                self._server_thread.join(timeout=2.0)
                self._server_thread = None
            self._is_hub = False

    def _send_rpc_once(self, body: bytes) -> tuple[int, str]:
        """Execute one POST /api/rpc over the cached persistent HTTP connection."""
        if self._rpc_conn is None:
            self._rpc_conn = http.client.HTTPConnection(self.host, self.port, timeout=5.0)
        self._rpc_conn.request(
            "POST",
            "/api/rpc",
            body=body,
            headers={
                "Content-Type": "application/json; charset=utf-8",
                "Connection": "keep-alive",
            },
        )
        resp = self._rpc_conn.getresponse()
        raw_resp = resp.read().decode("utf-8", errors="replace")
        if resp.will_close:
            self._rpc_conn.close()
            self._rpc_conn = None
        return resp.status, raw_resp

    def _post_rpc_to_hub(
        self,
        action: str,
        params: dict[str, Any],
        *,
        request_id: str | None = None,
    ) -> Any:
        """Forward an RPC call to an existing Hub process using a persistent HTTP connection."""
        rpc_envelope: dict[str, Any] = {"action": action, "params": params}
        if request_id:
            rpc_envelope["request_id"] = request_id
        body = json.dumps(rpc_envelope, ensure_ascii=False).encode("utf-8")
        with self._rpc_lock:
            try:
                status, raw_resp = self._send_rpc_once(body)
            except (http.client.HTTPException, ConnectionError, OSError):
                # Persistent keep-alive socket may have gone stale; reconnect once before failing over.
                self._close_rpc_conn_unlocked()
                try:
                    status, raw_resp = self._send_rpc_once(body)
                except (http.client.HTTPException, ConnectionError, OSError):
                    self._close_rpc_conn_unlocked()
                    raise

        if status >= 400:
            try:
                err_json = json.loads(raw_resp)
                raise RuntimeError(err_json.get("error", raw_resp))
            except json.JSONDecodeError as parse_exc:
                raise RuntimeError(f"Hub HTTP {status}: {raw_resp}") from parse_exc

        resp_data = json.loads(raw_resp)
        if not resp_data.get("ok"):
            raise RuntimeError(resp_data.get("error", "Unknown RPC error"))
        return resp_data.get("result")

    def call(self, action: str, params: dict[str, Any] | None = None) -> Any:
        """Execute an action via Hub locally or over HTTP, failing over if Hub died."""
        payload = dict(params or {})
        if action == "init_workflow" and not (payload.get("conversation_id") or "").strip():
            payload["conversation_id"] = self.session_id
        if self._is_hub:
            return self._dispatch_local(action, payload)

        request_id = uuid.uuid4().hex
        try:
            return self._post_rpc_to_hub(action, payload, request_id=request_id)
        except (http.client.HTTPException, ConnectionError, OSError):
            # Hub may have exited; attempt to promote this process to Hub.
            if self.start():
                return self._dispatch_rpc_idempotent(action, payload, request_id=request_id)
            # Another sibling process won the Hub race; retry RPC once.
            return self._post_rpc_to_hub(action, payload, request_id=request_id)
