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

from agent_tracker_mcp.server import resolve_dashboard_urls

DEFAULT_REPO_URL = "git+https://github.com/minhtan2510/agent-tracker-mcp"
SERVER_KEY = "agent-tracker"
UI_COMMAND_NAME = "agent-tracker-dashboard"
RULES_START_MARKER = "<!-- AGENT_TRACKER_START -->"
RULES_END_MARKER = "<!-- AGENT_TRACKER_END -->"

AGENT_TRACKER_RULES_BLOCK = """<!-- AGENT_TRACKER_START -->
## Agent Tracker (MCP)

When the `agent-tracker` MCP server is available, you MUST call `init_workflow(t, st, ag?)` as your **very first tool call** before reading/editing files, running commands, or invoking subagents on ANY task that uses tools (coding, debugging, refactoring, research, shell commands). Only skip tracking when answering purely from text with zero tool calls.

### Workflow
1. **Start**: Call `init_workflow(t, st, ag?)` before the first action (`t`=task title, `st`=list of step titles, `ag`=default agent, default `"Main Agent"`), then immediately call `update_step(i=1, s="running", ...)` for step 1.
2. **Track steps**: Call `update_step(i, s, d?, ag?, f?, a?, pa?, wf?)` with 1-based step index `i` and status `s` (`pending|running|done|error|skipped`). Setting a step to `"running"` auto-completes prior `"running"` and `"pending"` steps for the same agent (`ag`) only — mark unused earlier steps `"skipped"` before advancing if needed.
3. **File/research ops (Balanced)**: Pass the step's primary file/query via `f` and action `a` (`read|edit|write|search|research|delete`) directly in `update_step`. Call `report_file_activity(ag, a, f, d?, pa?, i?, wf?)` only for additional notable files/ops in the same step (do not spam trivial reads).
4. **Subagents & Swarm**: For delegated work (`invoke_subagent` / `/swarm`), register/update each worker immediately with `set_agent_status(ag="<Role>", s="running"|"done"|"error", pa="Main Agent", d?, wf?)` (no extra step required), or use `add_step(t, ag?, after?, pa?, wf?)` + `update_step(...)` / `report_file_activity(...)`. Include `wf="<wf_id>"` and `pa="<Parent>"` in worker prompts so isolated workers update the coordinator's workflow directly. Use `log_event(m, lv?, ag?, wf?)` (`info|success|warn|error`) only for key warnings/errors.
5. **Finish**: Always call `finish_workflow(s="done"|"error", d?, wf?)` before your final reply.

### Rules
- Use the exact short parameter names above (`t`, `st`, `i`, `s`, `d`, `ag`, `f`, `a`, `pa`, `m`, `lv`, `after`, `wf`) when calling `agent-tracker` tools.
- Never let a tracker failure block the user's task; if a tracker call fails, briefly note the exact error in one line and continue the task (do not silently disable tracking for later turns).
<!-- AGENT_TRACKER_END -->"""

_LAUNCHER_PY = '''#!/usr/bin/env python3
"""Open the Agent Tracker Web Dashboard in the default browser."""

import os
import webbrowser

host = os.environ.get("AGENT_TRACKER_DISPLAY_HOST", "").strip() or "agent-tracker.localhost"
raw_port = os.environ.get("AGENT_TRACKER_PORT", "8765").strip()
try:
    port = int(raw_port)
    if not (0 <= port <= 65535):
        port = 8765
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


def _resolve_uv_command() -> str:
    """Resolve `uv` executable path, preferring absolute path on macOS GUI apps."""
    if platform.system() != "Darwin":
        return "uv"
    found = shutil.which("uv")
    if found:
        return found
    for candidate in (
        Path("/opt/homebrew/bin/uv"),
        Path("/usr/local/bin/uv"),
        Path.home() / ".local" / "bin" / "uv",
    ):
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    return "uv"


def build_server_entry(local: bool = False, repo_url: str = DEFAULT_REPO_URL) -> dict[str, Any]:
    """Build the mcpServers['agent-tracker'] entry."""
    if local:
        exe_name = "agent-tracker-mcp.exe" if platform.system() == "Windows" else "agent-tracker-mcp"
        # Keep the virtualenv symlink directory intact (do not resolve sys.executable to system Python).
        venv_candidate = Path(os.path.abspath(sys.executable)).parent / exe_name
        command = str(venv_candidate) if venv_candidate.exists() else (shutil.which("agent-tracker-mcp") or "agent-tracker-mcp")
        return {"command": command}

    return {
        "command": _resolve_uv_command(),
        "args": [
            "run",
            "--with",
            f"agent-tracker-mcp @ {repo_url}",
            "agent-tracker-mcp",
        ],
    }


def _next_backup_path(target: Path) -> Path:
    """Return the next available backup path (.bak, .bak.1, .bak.2, ...)."""
    first = target.with_name(f"{target.name}.bak")
    if not first.exists():
        return first
    idx = 1
    while True:
        candidate = target.with_name(f"{target.name}.bak.{idx}")
        if not candidate.exists():
            return candidate
        idx += 1


def _is_antigravity_config(config_path: Path) -> bool:
    """Return True if config_path targets an Antigravity MCP config file."""
    resolved = config_path.expanduser().resolve(strict=False)
    expected = (Path.home() / ".gemini" / "config" / "mcp_config.json").resolve(strict=False)
    return resolved == expected or resolved.parts[-3:] == (".gemini", "config", "mcp_config.json")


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
        raw = config_path.read_text(encoding="utf-8-sig")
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
        backup_path = _next_backup_path(config_path)
        shutil.copy2(config_path, backup_path)

    config_path.write_text(
        json.dumps(data, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    return status, backup_path


def default_bin_dir() -> Path:
    """Return the standard user-local bin directory (~/.local/bin)."""
    return Path.home() / ".local" / "bin"


def default_gemini_rules_path() -> Path:
    """Return the default Antigravity global rules file path (~/.gemini/GEMINI.md)."""
    return Path.home() / ".gemini" / "GEMINI.md"


def install_gemini_rules(
    rules_path: Path | None = None,
    *,
    force: bool = False,
    dry_run: bool = False,
) -> tuple[str, Path | None]:
    """Safely append or update the Agent Tracker rules block in GEMINI.md.

    Returns:
        Tuple of (status, backup_path) where status is 'created', 'appended',
        'updated', or 'skipped'.
    """
    target = (rules_path or default_gemini_rules_path()).expanduser()
    if not target.exists():
        if not dry_run:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(AGENT_TRACKER_RULES_BLOCK + "\n", encoding="utf-8")
        return "created", None

    existing = target.read_text(encoding="utf-8-sig")
    start_count = existing.count(RULES_START_MARKER)
    end_count = existing.count(RULES_END_MARKER)

    if start_count != end_count:
        raise ValueError(
            f"Unpaired Agent Tracker rule markers in {target} "
            f"(found {start_count} start and {end_count} end markers)."
        )
    if start_count > 1:
        raise ValueError(
            f"Multiple Agent Tracker rule blocks ({start_count}) found in {target}; "
            "please deduplicate them manually first."
        )

    if start_count == 1:
        start_idx = existing.find(RULES_START_MARKER)
        end_idx = existing.find(RULES_END_MARKER)
        if start_idx > end_idx:
            raise ValueError(
                f"Reversed Agent Tracker rule markers in {target} "
                f"({RULES_END_MARKER} appears before {RULES_START_MARKER})."
            )
        end_pos = end_idx + len(RULES_END_MARKER)
        current_block = existing[start_idx:end_pos]
        if current_block == AGENT_TRACKER_RULES_BLOCK and not force:
            return "skipped", None
        new_content = existing[:start_idx] + AGENT_TRACKER_RULES_BLOCK + existing[end_pos:]
        if not new_content.endswith("\n"):
            new_content += "\n"
        status = "updated"
    else:
        if existing.strip():
            new_content = existing.rstrip() + "\n\n" + AGENT_TRACKER_RULES_BLOCK + "\n"
        else:
            new_content = AGENT_TRACKER_RULES_BLOCK + "\n"
        status = "appended"

    if dry_run:
        return status, None

    backup_path = _next_backup_path(target)
    shutil.copy2(target, backup_path)
    target.write_text(new_content, encoding="utf-8")
    return status, backup_path


def install_ui_launcher(
    bin_dir: Path | None = None,
    *,
    dry_run: bool = False,
) -> Path:
    """Install a global `agent-tracker-dashboard` launcher into bin_dir (~/.local/bin).

    On Windows, writes `agent-tracker-dashboard.cmd` alongside `agent-tracker-dashboard.py`.
    On POSIX (Linux/macOS), writes an executable `agent-tracker-dashboard` script.
    """
    target_dir = (bin_dir or default_bin_dir()).expanduser()
    is_windows = platform.system() == "Windows"

    if is_windows:
        script_path = target_dir / f"{UI_COMMAND_NAME}.py"
        launcher_path = target_dir / f"{UI_COMMAND_NAME}.cmd"
        if not dry_run:
            target_dir.mkdir(parents=True, exist_ok=True)
            script_path.write_text(_LAUNCHER_PY, encoding="utf-8")
            cmd_content = (
                "@echo off\r\n"
                "where py >nul 2>nul\r\n"
                "if %errorlevel%==0 (\r\n"
                f'  py -3 "%~dp0{UI_COMMAND_NAME}.py" %*\r\n'
                ") else (\r\n"
                f'  python "%~dp0{UI_COMMAND_NAME}.py" %*\r\n'
                ")\r\n"
            )
            with launcher_path.open("w", encoding="utf-8", newline="") as fh:
                fh.write(cmd_content)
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
    return resolve_dashboard_urls()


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
            print(f"     - Command : {UI_COMMAND_NAME}")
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
    parser.add_argument(
        "--no-rules",
        action="store_true",
        help="Skip appending Agent Tracker rules to ~/.gemini/GEMINI.md.",
    )
    parser.add_argument(
        "--rules-path",
        type=Path,
        default=None,
        help="Explicit path to GEMINI.md rules file (default: ~/.gemini/GEMINI.md).",
    )
    args = parser.parse_args(argv)

    entry = build_server_entry(local=args.local, repo_url=args.repo_url)

    if args.config is not None:
        custom_path = args.config.expanduser()
        custom_label = "Antigravity" if _is_antigravity_config(custom_path) else "Custom"
        targets = [(custom_label, custom_path)]
    else:
        clients = detect_mcp_clients()
        if args.yes:
            existing = [(label, path) for label, path, exists in clients if exists]
            targets = existing if existing else [(clients[0][0], clients[0][1])]
        else:
            targets = _prompt_targets(clients)
            print("\n" + "-" * 60)

    any_succeeded = False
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
            except (ValueError, OSError) as exc:
                print(f"[ERROR] {label} ({path}): {exc}", file=sys.stderr)
                exit_code = 1
                continue

            any_succeeded = True
            prefix = "[DRY-RUN] " if args.dry_run else ""
            if status == "skipped":
                print(f"{prefix}[SKIP] {label} ({path}): '{SERVER_KEY}' already exists (use --force to overwrite).")
            else:
                bak_note = f" (backup: {backup_path})" if backup_path else ""
                print(f"{prefix}[OK] {label} ({path}): {status}{bak_note}.")

    has_antigravity = any(label == "Antigravity" for label, _ in targets)
    should_install_rules = (not args.no_rules) and (args.rules_path is not None or has_antigravity)
    if (not args.no_rules) and args.config is not None and (not has_antigravity) and args.rules_path is None:
        print("[INFO] Custom --config path provided; pass --rules-path if you also want to install GEMINI.md rules.")

    if should_install_rules:
        rules_target = (args.rules_path or default_gemini_rules_path()).expanduser()
        proceed_rules = True
        if not args.yes and not args.dry_run:
            answer = input(
                f"Append/update Agent Tracker rules in {rules_target}? [Y/n]: "
            ).strip().lower()
            proceed_rules = answer in ("", "y", "yes")
        if proceed_rules:
            try:
                rules_status, rules_bak = install_gemini_rules(
                    rules_target,
                    force=args.force,
                    dry_run=args.dry_run,
                )
            except (ValueError, OSError) as exc:
                print(f"[ERROR] Antigravity Rules ({rules_target}): {exc}", file=sys.stderr)
                exit_code = 1
            else:
                any_succeeded = True
                prefix = "[DRY-RUN] " if args.dry_run else ""
                if rules_status == "skipped":
                    print(f"{prefix}[SKIP] Antigravity Rules ({rules_target}): already up to date.")
                else:
                    bak_note = f" (backup: {rules_bak})" if rules_bak else ""
                    print(f"{prefix}[OK] Antigravity Rules ({rules_target}): {rules_status}{bak_note}.")

    launcher_path: Path | None = None
    launcher_in_path = True
    launcher_ok = False
    if not args.no_launcher:
        try:
            launcher_path = install_ui_launcher(args.bin_dir, dry_run=args.dry_run)
        except OSError as exc:
            print(f"[ERROR] UI Launcher: {exc}", file=sys.stderr)
            exit_code = 1
        else:
            launcher_ok = True
            any_succeeded = True
            path_entries = [Path(p).expanduser().resolve() for p in os.environ.get("PATH", "").split(os.pathsep) if p]
            launcher_in_path = launcher_path.parent.resolve() in path_entries
            if not launcher_in_path:
                print(f"[INFO] Add {launcher_path.parent} to your PATH to run '{UI_COMMAND_NAME}' from anywhere.")

    if exit_code == 0 and any_succeeded:
        _print_dashboard_summary(
            launcher_installed=launcher_ok,
            launcher_path=launcher_path,
            launcher_in_path=launcher_in_path,
        )

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
