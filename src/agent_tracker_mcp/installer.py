"""Auto-installer CLI to safely append agent-tracker into MCP client configs."""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import stat
import sys
from pathlib import Path
from typing import Any

DEFAULT_REPO_URL = "git+https://github.com/minhtan2510/gemini-agent-tracker"
SERVER_KEY = "agent-tracker"
UI_COMMAND_NAME = "gemini-tracker-dashboard"

_LAUNCHER_PY = '''#!/usr/bin/env python3
"""Open the Agent Tracker Web Dashboard in the default browser."""

import os
import webbrowser

host = os.environ.get("AGENT_TRACKER_DISPLAY_HOST", "").strip() or "tracker.localhost"
raw_port = os.environ.get("AGENT_TRACKER_PORT", "8765").strip()
try:
    port = int(raw_port)
except ValueError:
    port = 8765

url = f"http://{host}:{port}"
print(f"Opening Agent Tracker Dashboard: {url}")
webbrowser.open(url)
'''


def _claude_desktop_config_path() -> Path:
    """Return the platform-specific Claude Desktop config path."""
    system = platform.system()
    home = Path.home()
    if system == "Darwin":
        return home / "Library" / "Application Support" / "Claude" / "claude_desktop_config.json"
    if system == "Windows":
        appdata = os.environ.get("APPDATA", "").strip()
        base = Path(appdata) if appdata else (home / "AppData" / "Roaming")
        return base / "Claude" / "claude_desktop_config.json"
    return home / ".config" / "Claude" / "claude_desktop_config.json"


def detect_mcp_clients() -> list[tuple[str, Path, bool]]:
    """Return known MCP clients as (label, config_path, exists)."""
    home = Path.home()
    candidates = [
        ("Antigravity", home / ".gemini" / "config" / "mcp_config.json"),
        ("Cursor", home / ".cursor" / "mcp.json"),
        ("Claude Desktop", _claude_desktop_config_path()),
    ]
    return [(label, path, path.exists()) for label, path in candidates]


def build_server_entry(local: bool = False, repo_url: str = DEFAULT_REPO_URL) -> dict[str, Any]:
    """Build the mcpServers['agent-tracker'] entry."""
    if local:
        exe_name = "agent-tracker-mcp.exe" if platform.system() == "Windows" else "agent-tracker-mcp"
        venv_candidate = Path(sys.executable).resolve().parent / exe_name
        command = str(venv_candidate) if venv_candidate.exists() else (shutil.which("agent-tracker-mcp") or "agent-tracker-mcp")
        return {"command": command}

    return {
        "command": "uv",
        "args": [
            "run",
            "--with",
            f"agent-tracker-mcp @ {repo_url}",
            "agent-tracker-mcp",
        ],
    }


def install_to_config(
    config_path: Path,
    entry: dict[str, Any],
    *,
    force: bool = False,
    dry_run: bool = False,
) -> tuple[str, Path | None]:
    """Safely merge the agent-tracker entry into a JSON MCP config file.

    Returns:
        Tuple of (status, backup_path) where status is 'created', 'updated',
        'overwritten', or 'skipped'.
    """
    existed = config_path.exists()
    backup_path: Path | None = None

    if existed:
        raw = config_path.read_text(encoding="utf-8")
        try:
            data = json.loads(raw) if raw.strip() else {}
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid JSON in {config_path}: {exc}") from exc
        if not isinstance(data, dict):
            raise ValueError(f"Root JSON value in {config_path} must be an object.")
    else:
        data = {}

    mcp_servers = data.get("mcpServers")
    if mcp_servers is None:
        mcp_servers = {}
        data["mcpServers"] = mcp_servers
    elif not isinstance(mcp_servers, dict):
        raise ValueError(f"'mcpServers' in {config_path} must be a JSON object.")

    already_present = SERVER_KEY in mcp_servers
    if already_present and not force:
        return "skipped", None

    mcp_servers[SERVER_KEY] = entry
    status = "overwritten" if already_present else ("updated" if existed else "created")

    if dry_run:
        return status, None

    config_path.parent.mkdir(parents=True, exist_ok=True)
    if existed:
        backup_path = config_path.with_name(f"{config_path.name}.bak")
        shutil.copy2(config_path, backup_path)

    config_path.write_text(
        json.dumps(data, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    return status, backup_path


def default_bin_dir() -> Path:
    """Return the standard user-local bin directory (~/.local/bin)."""
    return Path.home() / ".local" / "bin"


def install_ui_launcher(
    bin_dir: Path | None = None,
    *,
    dry_run: bool = False,
) -> Path:
    """Install a global `agent-tracker-ui` launcher into bin_dir (~/.local/bin).

    On Windows, writes `agent-tracker-ui.cmd` alongside `agent-tracker-ui.py`.
    On POSIX (Linux/macOS), writes an executable `agent-tracker-ui` script.
    """
    target_dir = (bin_dir or default_bin_dir()).expanduser()
    is_windows = platform.system() == "Windows"

    if is_windows:
        script_path = target_dir / f"{UI_COMMAND_NAME}.py"
        launcher_path = target_dir / f"{UI_COMMAND_NAME}.cmd"
        if not dry_run:
            target_dir.mkdir(parents=True, exist_ok=True)
            script_path.write_text(_LAUNCHER_PY, encoding="utf-8")
            launcher_path.write_text(
                f'@echo off\r\npython "%~dp0{UI_COMMAND_NAME}.py" %*\r\n',
                encoding="utf-8",
            )
        return launcher_path

    launcher_path = target_dir / UI_COMMAND_NAME
    if not dry_run:
        target_dir.mkdir(parents=True, exist_ok=True)
        launcher_path.write_text(_LAUNCHER_PY, encoding="utf-8")
        current_mode = launcher_path.stat().st_mode
        launcher_path.chmod(current_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return launcher_path


def _prompt_targets(clients: list[tuple[str, Path, bool]]) -> list[tuple[str, Path]]:
    """Interactively ask the user which detected MCP client configs to update."""
    existing = [(label, path) for label, path, exists in clients if exists]
    if not existing:
        default_label, default_path, _ = clients[0]
        answer = input(
            f"No existing MCP config found. Create {default_label} config at {default_path}? [Y/n]: "
        ).strip().lower()
        if answer in ("", "y", "yes"):
            return [(default_label, default_path)]
        return []

    print("Detected MCP client configs:")
    for idx, (label, path) in enumerate(existing, start=1):
        print(f"  [{idx}] {label}: {path}")
    print("  [a] All detected")

    raw = input("Select targets (comma-separated numbers, or 'a' for all) [a]: ").strip().lower()
    if raw in ("", "a", "all"):
        return existing

    selected: list[tuple[str, Path]] = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            idx = int(part)
        except ValueError:
            print(f"Ignoring invalid selection: {part}")
            continue
        if 1 <= idx <= len(existing):
            item = existing[idx - 1]
            if item not in selected:
                selected.append(item)
        else:
            print(f"Ignoring out-of-range selection: {part}")
    return selected


def _dashboard_url() -> tuple[str, str]:
    """Return (friendly_url, fallback_url) based on environment configuration."""
    host = os.environ.get("AGENT_TRACKER_DISPLAY_HOST", "").strip() or "tracker.localhost"
    raw_port = os.environ.get("AGENT_TRACKER_PORT", "8765").strip()
    try:
        port = int(raw_port)
    except ValueError:
        port = 8765
    return f"http://{host}:{port}", f"http://127.0.0.1:{port}"


def _print_dashboard_summary(
    *,
    launcher_installed: bool,
    launcher_path: Path | None = None,
    launcher_in_path: bool = True,
) -> None:
    """Print clear post-install instructions for opening the Web Dashboard."""
    friendly_url, fallback_url = _dashboard_url()
    print("\nNext steps:")
    print("  1. Reload/restart your MCP client so 'agent-tracker' is loaded.")
    print("  2. Open the dashboard once a workflow starts:")
    if launcher_installed:
        if launcher_in_path:
            print(f"     - Command : {UI_COMMAND_NAME}   (run directly without './')")
        elif launcher_path is not None:
            print(f"     - Command : {launcher_path}   (or add {launcher_path.parent} to PATH)")
    print(f"     - URL     : {friendly_url}  (fallback: {fallback_url})")


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for `agent-tracker-install`."""
    parser = argparse.ArgumentParser(
        prog="agent-tracker-install",
        description="Safely append agent-tracker-mcp into Antigravity, Cursor, or Claude Desktop MCP config.",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=None,
        help="Explicit path to an MCP JSON config file (skips auto-detection).",
    )
    parser.add_argument(
        "--local",
        action="store_true",
        help="Use the local agent-tracker-mcp executable instead of `uv run --with ...`.",
    )
    parser.add_argument(
        "--repo-url",
        default=DEFAULT_REPO_URL,
        help=f"Git repository URL for uv mode (default: {DEFAULT_REPO_URL}).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Overwrite existing 'agent-tracker' entry if already present.",
    )
    parser.add_argument(
        "--yes",
        "-y",
        action="store_true",
        help="Non-interactive mode: update all detected configs (or create Antigravity config if none exist).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview changes without writing files.",
    )
    parser.add_argument(
        "--no-launcher",
        action="store_true",
        help=f"Skip installing the global '{UI_COMMAND_NAME}' command in ~/.local/bin.",
    )
    parser.add_argument(
        "--bin-dir",
        type=Path,
        default=None,
        help=f"Directory for the global '{UI_COMMAND_NAME}' command (default: ~/.local/bin).",
    )
    args = parser.parse_args(argv)

    entry = build_server_entry(local=args.local, repo_url=args.repo_url)

    if args.config is not None:
        targets = [("Custom", args.config.expanduser())]
    else:
        clients = detect_mcp_clients()
        if args.yes:
            existing = [(label, path) for label, path, exists in clients if exists]
            targets = existing if existing else [(clients[0][0], clients[0][1])]
        else:
            targets = _prompt_targets(clients)

    if not targets:
        print("No target configs selected.")
        exit_code = 0
    else:
        exit_code = 0
        for label, path in targets:
            try:
                status, backup_path = install_to_config(
                    path,
                    entry,
                    force=args.force,
                    dry_run=args.dry_run,
                )
            except ValueError as exc:
                print(f"[ERROR] {label} ({path}): {exc}", file=sys.stderr)
                exit_code = 1
                continue

            prefix = "[DRY-RUN] " if args.dry_run else ""
            if status == "skipped":
                print(f"{prefix}[SKIP] {label} ({path}): '{SERVER_KEY}' already exists (use --force to overwrite).")
            else:
                bak_note = f" (backup: {backup_path})" if backup_path else ""
                print(f"{prefix}[OK] {label} ({path}): {status}{bak_note}.")

    launcher_path: Path | None = None
    launcher_in_path = True
    if not args.no_launcher:
        launcher_path = install_ui_launcher(args.bin_dir, dry_run=args.dry_run)
        prefix = "[DRY-RUN] " if args.dry_run else ""
        print(f"{prefix}[OK] Global UI command installed: {launcher_path}")
        path_entries = [Path(p).expanduser().resolve() for p in os.environ.get("PATH", "").split(os.pathsep) if p]
        launcher_in_path = launcher_path.parent.resolve() in path_entries
        if not launcher_in_path:
            print(f"[INFO] Add {launcher_path.parent} to your PATH to run '{UI_COMMAND_NAME}' from anywhere.")

    if targets or not args.no_launcher:
        _print_dashboard_summary(
            launcher_installed=not args.no_launcher,
            launcher_path=launcher_path,
            launcher_in_path=launcher_in_path,
        )

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
