import os
import subprocess
import sys
import time
from pathlib import Path

from . import __version__, fsutil, slurm
from .config import TERMINAL_EVENTS, Config

WAIT_USAGE = "usage: mdwatch wait JOBID... [--dir DIR]... [--timeout SECONDS] [--any|--fail-fast] [--on EVENT,...]\n"
_TERMINAL = frozenset(TERMINAL_EVENTS.split())
_OPTS_WITH_VALUE = {"--timeout", "--on", "--since", "--rc", "--dir"}


def cancel_reason(cfg: Config, jobid: str) -> str:
    try:
        text = (cfg.home / "intent" / jobid).read_text()
    except OSError:
        return ""
    return text.split("|", 1)[1].rstrip("\n") if "|" in text else ""


def _event_files(cfg: Config, jobid: str) -> list[Path]:
    return sorted((cfg.home / "events").glob(f"*_{jobid}_*.json"))


def terminal_state(cfg: Config, jobid: str) -> str:
    for f in reversed(_event_files(cfg, jobid)):
        state = f.stem.rsplit("_", 1)[-1]
        if state in _TERMINAL:
            return state
    state = slurm.sacct_state(cfg, jobid)
    return state if state and not slurm.is_running_state(state) else ""


def jobs_under(cfg: Config, dirs: list[str]) -> list[str]:
    return [
        jobid for jobid, wd in slurm.squeue_dirs(cfg)
        if any(wd == d or wd.startswith(d + "/") for d in dirs)
    ]


def _newer_event(cfg: Config, jobid: str, state: str, t0: int) -> Path | None:
    for f in sorted((cfg.home / "events").glob(f"*_{jobid}_{state}.json")):
        try:
            if f.stat().st_mtime > t0:
                return f
        except OSError:
            continue
    return None


def _warn_standing(cfg: Config, jobid: str, on: list[str]) -> None:
    files = _event_files(cfg, jobid)
    if not files:
        return
    newest = files[-1]
    ts, _, rest = newest.stem.partition("_")
    state = rest.partition("_")[2]
    if state in on:
        sys.stderr.write(
            f"mdwatch wait: {jobid} {state} already raised at {ts} (event: {newest}); "
            "not counted, use --since to replay\n")


def _installed_version_differs() -> str | None:
    self_path = os.environ.get("MDWATCH_SELF")
    if not self_path:
        return None
    try:
        out = subprocess.run(
            [self_path, "version"], capture_output=True, text=True, errors="replace",
            timeout=10, check=False,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None
    if out[:8] == "mdwatch " and out[8:9].isdigit() and out != f"mdwatch {__version__}":
        return self_path
    return None


def cmd_wait(cfg: Config, args) -> int:
    argv = list(args.args)
    ids: list[str] = []
    dirs: list[str] = []
    timeout = 0
    stop_on = ""
    on: list[str] = []
    t0: int | None = None
    rc = 0
    i = 0
    try:
        while i < len(argv):
            a = argv[i]
            if a in ("--any", "--fail-fast"):
                stop_on = "any" if a == "--any" else "fail"
                i += 1
            elif a in _OPTS_WITH_VALUE:
                val = argv[i + 1] if i + 1 < len(argv) else ""
                i += 2
                if a == "--timeout":
                    timeout = int(val)
                elif a == "--on":
                    on = val.replace(",", " ").split()
                elif a == "--since":
                    t0 = int(val)
                elif a == "--rc":
                    rc = int(val)
                else:
                    if not os.path.isdir(val):
                        sys.stderr.write(f"mdwatch wait: not a directory: {val}\n")
                        return 2
                    dirs.append(os.path.realpath(val))
            else:
                jid = a.split(".", 1)[0]
                if jid not in ids:
                    ids.append(jid)
                i += 1
    except ValueError:
        sys.stderr.write(WAIT_USAGE)
        return 2
    if not ids and not dirs:
        sys.stderr.write(WAIT_USAGE)
        return 2

    interval = int(cfg.get("wait_interval"))
    start = time.monotonic()
    standing = bool(on) and t0 is None
    if t0 is None:
        t0 = fsutil.now()
    done: dict[str, str] = {}
    while True:
        if dirs:
            for jid in jobs_under(cfg, dirs):
                if jid not in ids:
                    ids.append(jid)
            if not ids:
                sys.stderr.write(f"mdwatch wait: no queued jobs under {' '.join(dirs)}\n")
                return 2
        if standing:
            standing = False
            for jid in ids:
                _warn_standing(cfg, jid, on)
        for jid in ids:
            if jid in done:
                continue
            for st in on:
                f = _newer_event(cfg, jid, st, t0)
                if f:
                    print(f"{jid} {st}", flush=True)
                    sys.stderr.write(f"event: {f}\n")
                    return 3
            s = terminal_state(cfg, jid)
            if not s:
                continue
            if s == "CANCELLED" and cancel_reason(cfg, jid):
                s = "CANCELLED_EXPECTED"
            done[jid] = s
            print(f"{jid} {s}", flush=True)
            ok = s in ("FINISHED", "CANCELLED_EXPECTED")
            if not ok:
                rc = 1
            if (stop_on == "any" or (stop_on == "fail" and not ok)) and len(done) < len(ids):
                left = "".join(f"{j} " for j in ids if j not in done)
                sys.stderr.write(f"still waiting on: {left}\n")
                return rc
        if len(done) == len(ids):
            return rc
        elapsed = time.monotonic() - start
        if timeout > 0 and elapsed >= timeout:
            sys.stderr.write(f"timeout after {timeout}s\n")
            return 124
        time.sleep(interval)
        new_self = _installed_version_differs()
        if new_self:
            left_ids = [j for j in ids if j not in done]
            opts: list[str] = []
            for d in dirs:
                opts += ["--dir", d]
            if stop_on == "any":
                opts.append("--any")
            elif stop_on == "fail":
                opts.append("--fail-fast")
            if on:
                opts += ["--on", ",".join(on)]
            if timeout > 0:
                opts += ["--timeout", str(max(1, int(timeout - (time.monotonic() - start))))]
            os.execv(new_self, [new_self, "wait", *left_ids, *opts, "--since", str(t0), "--rc", str(rc)])
