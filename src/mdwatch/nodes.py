import os
import shlex
import signal
import subprocess

from . import fsutil
from .attention import epoch
from .index import open_index

_FIELDS = ("node", "layer", "partition", "recheck", "status", "reason")
_EVIDENCE = frozenset({"SLOW", "NODE_FAIL"})


def _run(cmd: list[str], timeout: int) -> subprocess.CompletedProcess:
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                            errors="replace", start_new_session=True)
    try:
        out, err = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.communicate()
        raise
    return subprocess.CompletedProcess(cmd, proc.returncode, out, err)


def excluded(cfg) -> tuple[list[dict], str | None]:
    setting = str(cfg.get("excluded_cmd"))
    try:
        cmd = shlex.split(setting)
    except ValueError as e:
        return [], f"excluded_cmd failed: {e}"
    if not cmd:
        return [], None
    timeout = int(cfg.get("probe_timeout"))
    try:
        p = _run(cmd, timeout)
    except subprocess.TimeoutExpired:
        return [], f"excluded_cmd failed: timed out after {timeout}s"
    except (OSError, subprocess.SubprocessError) as e:
        return [], f"excluded_cmd failed: {e}"
    if p.returncode != 0:
        detail = (p.stderr.strip().splitlines() or [f"exit {p.returncode}"])[-1]
        return [], f"excluded_cmd failed: exit {p.returncode}: {detail}"
    entries, bad = [], 0
    for line in p.stdout.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t", len(_FIELDS) - 1)
        if len(parts) != len(_FIELDS) or not parts[0].strip():
            bad += 1
            continue
        entries.append(dict(zip(_FIELDS, (x.strip() for x in parts), strict=True)))
    note = f"excluded_cmd: {bad} malformed line{'s' if bad != 1 else ''} skipped" if bad else None
    return entries, note


def suspects(events: list[dict], excluded: set[str], now: int, days: int) -> list[dict]:
    horizon = now - days * 86400
    found: dict[str, dict] = {}
    for e in events:
        if e.get("state") not in _EVIDENCE or epoch(str(e.get("ts", "")), now) < horizon:
            continue
        for node in str(e.get("node") or "").split(","):
            node = node.strip()
            if not node or node in excluded:
                continue
            s = found.setdefault(node, {"node": node, "jobs": [], "states": [], "last_ts": ""})
            jobid = str(e.get("jobid"))
            if jobid not in s["jobs"]:
                s["jobs"].append(jobid)
            if e["state"] not in s["states"]:
                s["states"].append(e["state"])
            s["last_ts"] = max(s["last_ts"], str(e.get("ts", "")))
    return sorted(found.values(), key=lambda s: s["last_ts"], reverse=True)


def report(cfg, index=None) -> dict:
    index = index or open_index(cfg)
    entries, error = excluded(cfg)
    days = int(cfg.get("slow_memory"))
    return {
        "excluded": entries,
        "excluded_error": error,
        "suspects": suspects(index.records("job_event"), {e["node"] for e in entries},
                             fsutil.now(), days),
        "suspect_days": days,
    }
