import json
import os
import shlex
import shutil
import subprocess
import sys
import time
from pathlib import Path

from . import fsutil
from .config import SETTINGS, Config

MARK = "# MDWATCH"

HOOK = """\
#!/usr/bin/env bash
# mdwatch hook: append every event as one line to hooks.log in the mdwatch home
event=$(tr -d '\\n' | tr -s ' ') || exit 0
echo "$(date -u +%FT%T) $event" >> "${MDWATCH_HOME:-$HOME/.mdwatch}/hooks.log"
"""


class NoScheduler(RuntimeError):
    pass


def self_path() -> Path:
    return Path(os.environ.get("MDWATCH_SELF") or sys.argv[0]).resolve()


def _run(cmd: list[str], stdin: str | None = None) -> subprocess.CompletedProcess | None:
    try:
        return subprocess.run(cmd, input=stdin, capture_output=True, text=True, timeout=30, check=False)
    except (OSError, subprocess.SubprocessError):
        return None


def _crontab() -> list[str] | None:
    r = _run(["crontab", "-l"])
    if r and r.returncode == 0:
        return r.stdout.splitlines()
    return [] if r and "no crontab for" in r.stderr else None


def _unit_dir() -> Path:
    base = os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config"
    return Path(base) / "systemd" / "user"


def active() -> str:
    if any(MARK in line for line in _crontab() or []):
        return "cron"
    r = _run(["systemctl", "--user", "is-enabled", "mdwatch.timer"])
    return "systemd-timer" if r and r.returncode == 0 else "none"


def current_bin() -> str:
    for line in _crontab() or []:
        if MARK in line:
            try:
                words = shlex.split(line.split(MARK)[0])
            except ValueError:
                continue
            if len(words) == 7 and words[-1] == "watch":
                return words[5]
    try:
        text = (_unit_dir() / "mdwatch.service").read_text()
    except OSError:
        r = _run(["systemctl", "--user", "cat", "mdwatch.service"])
        text = r.stdout if r else ""
    for line in text.splitlines():
        if line.startswith("ExecStart="):
            try:
                words = shlex.split(line[len("ExecStart="):].replace("%%", "%"))
            except ValueError:
                continue
            if len(words) == 2 and words[1] == "watch":
                return words[0]
    return ""


def _install_cron(bin_path: Path) -> bool:
    current = _crontab()
    if current is None:
        return False
    lines = [line for line in current if MARK not in line]
    lines.append(f"* * * * * {shlex.quote(str(bin_path))} watch {MARK}")
    r = _run(["crontab", "-"], "\n".join(lines) + "\n")
    return bool(r and r.returncode == 0)


def _unit_quote(path: str) -> str:
    escaped = path.replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%")
    return f'"{escaped}"'


def _install_systemd(bin_path: Path) -> bool:
    unit_dir = _unit_dir()
    unit_dir.mkdir(parents=True, exist_ok=True)
    (unit_dir / "mdwatch.service").write_text(
        "[Unit]\nDescription=mdwatch SLURM job watcher (one pass)\n\n"
        f"[Service]\nType=oneshot\nKillMode=process\nExecStart={_unit_quote(str(bin_path))} watch\n")
    (unit_dir / "mdwatch.timer").write_text(
        "[Unit]\nDescription=Run mdwatch every minute\n\n"
        "[Timer]\nOnBootSec=30\nOnUnitActiveSec=60\n\n[Install]\nWantedBy=timers.target\n")
    _run(["systemctl", "--user", "daemon-reload"])
    r = _run(["systemctl", "--user", "enable", "--now", "mdwatch.timer"])
    return bool(r and r.returncode == 0)


def install(cfg: Config, bin_path: Path) -> str:
    if active() != "systemd-timer" and _install_cron(bin_path):
        return "cron installed (every 1 min)"
    if _install_systemd(bin_path):
        return "systemd user timer installed (every 1 min, survives logout via linger)"
    raise NoScheduler(f"no scheduler available; run 'setsid nohup {bin_path} daemon >/dev/null 2>&1 &' as a last resort")


def remove() -> None:
    lines = _crontab()
    if lines and any(MARK in line for line in lines):
        kept = [line for line in lines if MARK not in line]
        _run(["crontab", "-"], "".join(f"{line}\n" for line in kept))
    _run(["systemctl", "--user", "disable", "--now", "mdwatch.timer"])
    for name in ("mdwatch.service", "mdwatch.timer"):
        (_unit_dir() / name).unlink(missing_ok=True)
    _run(["systemctl", "--user", "daemon-reload"])


def toml_value(v: object) -> str:
    if isinstance(v, str):
        return json.dumps(v)
    return repr(v)


def default_config() -> str:
    lines = ["# mdwatch configuration: every setting is shown commented out with its default", ""]
    for key, (_, default) in SETTINGS.items():
        lines.append(f"# {key} = {toml_value(default() if callable(default) else default)}")
    return "\n".join(lines) + "\n"


def cmd_install(cfg: Config, args) -> int:
    bin_path = self_path()
    for d in (cfg.home / "events", cfg.hooks_dir, cfg.home / "probes"):
        d.mkdir(parents=True, exist_ok=True)
    toml = cfg.home / "config.toml"
    if not toml.exists():
        fsutil.atomic_write(toml, default_config())
        print(f"wrote {toml}")
    hook = cfg.hooks_dir / "00-log-to-file.sh"
    if not hook.exists():
        fsutil.atomic_write(hook, HOOK, 0o755)
        print(f"wrote {hook}")
    link = Path.home() / ".local" / "bin" / "mdwatch"
    link.parent.mkdir(parents=True, exist_ok=True)
    if link.is_symlink() or not link.exists():
        tmp = link.with_name(f".mdwatch.{os.getpid()}")
        tmp.unlink(missing_ok=True)
        tmp.symlink_to(bin_path)
        os.replace(tmp, link)
        print(f"linked {link}")
    else:
        print(f"{link} exists and is not a link; left alone")
    try:
        print(install(cfg, bin_path))
    except NoScheduler as e:
        sys.stderr.write(f"{e}\n")
        return 1
    return 0


def cmd_remove(cfg, args) -> int:
    remove()
    print("schedulers removed (state and events kept)")
    return 0


def cmd_daemon(cfg: Config, args) -> int:
    interval = int(cfg.get("interval"))
    me = str(self_path())
    while True:
        subprocess.run([me, "watch"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
        time.sleep(interval)


def which_other(bin_path: Path) -> str:
    found = shutil.which("mdwatch")
    return found if found and Path(found).resolve() != bin_path.resolve() else ""
