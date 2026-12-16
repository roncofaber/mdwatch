import shlex
import subprocess
import sys

from . import fsutil
from .attention import epoch
from .index import open_index
from .jobs import TERMINAL, parse_tags
from .journal import Journal
from .slurm import topology

_FIELDS = ("node", "layer", "partition", "recheck", "status", "reason")
_EVIDENCE = frozenset({"SLOW", "NODE_FAIL"})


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
        code, stdout, stderr = fsutil.run_bounded(cmd, timeout)
    except (OSError, subprocess.SubprocessError) as e:
        return [], f"excluded_cmd failed: {e}"
    if code is None:
        return [], f"excluded_cmd failed: timed out after {timeout}s"
    if code != 0:
        detail = (stderr.strip().splitlines() or [f"exit {code}"])[-1]
        return [], f"excluded_cmd failed: exit {code}: {detail}"
    entries, bad = [], 0
    for line in stdout.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t", len(_FIELDS) - 1)
        if len(parts) != len(_FIELDS) or not parts[0].strip():
            bad += 1
            continue
        entries.append(dict(zip(_FIELDS, (x.strip() for x in parts), strict=True)))
    note = f"excluded_cmd: {bad} malformed line{'s' if bad != 1 else ''} skipped" if bad else None
    return entries, note


def _names(e: dict) -> list[str]:
    return [n.strip() for n in str(e.get("node") or "").split(",") if n.strip()]


def _rated(e: dict) -> bool:
    return "rate" in parse_tags(e.get("tags"))


def _healthy_job(node: str, after: int, events: list[dict], by_job: dict[str, list[tuple[int, dict]]],
                 now: int, window: int | None) -> tuple[str, int, str] | None:
    for jobid, evs in by_job.items():
        start = next(((n, e) for n, e in evs if e.get("state") == "STARTED"), None)
        if start is None or start[0] <= after or node not in _names(start[1]) or not _rated(start[1]):
            continue
        if any(e.get("state") == "SLOW" for _, e in evs):
            continue
        finished = next((e for _, e in evs if e.get("state") == "FINISHED"), None)
        if finished is not None:
            ts = int(epoch(str(finished.get("ts", "")), now))
            want = parse_tags(start[1].get("tags")).get("rate", "")
            try:
                got, need = float(finished["steps_per_s"]), float(want)
            except (KeyError, TypeError, ValueError):
                return jobid, ts, f"job {jobid} ended without a SLOW event"
            if got >= need:
                return jobid, ts, f"job {jobid} ran at {got:g} steps/s (rate={want})"
            continue
        if window is not None and not any(e.get("state") in TERMINAL for _, e in evs):
            ready = epoch(str(start[1].get("ts", "")), now) + window * 60
            if now > ready:
                return jobid, int(ready), f"job {jobid} ran {window} min without a SLOW event"
    return None


def _cluster_wide(e: dict, spells: list[tuple[str, str | None, set[str]]]) -> bool:
    ts, jobid = str(e.get("ts", "")), str(e.get("jobid"))
    return any(jobid in jobs or (start <= ts and (end is None or ts <= end)) for start, end, jobs in spells)


def cluster_spells(host_events: list[dict]) -> list[tuple[str, str | None, set[str]]]:
    spells: list[tuple[str, str | None, set[str]]] = []
    for h in host_events:
        if h.get("state") == "CLUSTER_SLOW":
            spells.append((str(h.get("ts", "")), None, set(str(h.get("jobs", "")).split(",")) - {""}))
        elif h.get("state") == "CLUSTER_RECOVERED" and spells and spells[-1][1] is None:
            start, _, jobs = spells[-1]
            spells[-1] = (start, str(h.get("ts", "")), jobs)
    return spells


def analyze(events: list[dict], excluded: set[str], now: int, days: int,
            clears: list[dict] = (), window: int | None = None, host_events: list[dict] = ()) -> dict:
    horizon = now - days * 86400
    spells = cluster_spells(list(host_events))
    pos = {str(e.get("id")): n for n, e in enumerate(events)}
    by_job: dict[str, list[tuple[int, dict]]] = {}
    for n, e in enumerate(events):
        if e.get("jobid") is not None:
            by_job.setdefault(str(e["jobid"]), []).append((n, e))
    found: dict[str, dict] = {}
    for n, e in enumerate(events):
        if e.get("state") not in _EVIDENCE or epoch(str(e.get("ts", "")), now) < horizon:
            continue
        if e.get("state") == "SLOW" and (_cluster_wide(e, spells) or excluded.intersection(_names(e))):
            continue
        for node in _names(e):
            if node in excluded:
                continue
            s = found.setdefault(node, {"node": node, "jobs": [], "states": [], "last_ts": "",
                                        "last_id": "", "evidence": []})
            jobid = str(e.get("jobid"))
            if jobid not in s["jobs"]:
                s["jobs"].append(jobid)
            if e["state"] not in s["states"]:
                s["states"].append(e["state"])
            s["last_ts"] = max(s["last_ts"], str(e.get("ts", "")))
            s["last_id"] = str(e.get("id"))
            s["evidence"].append((n, e))
    live, cleared = [], []
    for node, s in found.items():
        evidence = s.pop("evidence")
        mine = [c for c in clears if c.get("node") == node]
        manual = mine[-1] if mine else None
        if manual is not None:
            upto = manual.get("upto")
            if upto in pos:
                evidence = [x for x in evidence if x[0] > pos[upto]]
            else:
                evidence = [x for x in evidence if str(x[1].get("ts", "")) > str(manual.get("ts", ""))]
        if not evidence:
            cleared.append({"node": node, "by": manual.get("by", ""), "why": manual.get("why", ""),
                            "ts": manual.get("ts", "")})
            continue
        proof = _healthy_job(node, evidence[-1][0], events, by_job, now, window)
        if proof is not None:
            cleared.append({"node": node, "by": "auto", "why": proof[2],
                            "ts": fsutil.iso(proof[1])})
            continue
        live.append(s)
    live.sort(key=lambda s: s["last_ts"], reverse=True)
    cleared.sort(key=lambda c: c["ts"], reverse=True)
    return {"suspects": live, "cleared": cleared}


def suspects(events: list[dict], excluded: set[str], now: int, days: int) -> list[dict]:
    return analyze(events, excluded, now, days)["suspects"]


def report(cfg, index=None) -> dict:
    index = index or open_index(cfg)
    entries, error = excluded(cfg)
    days = int(cfg.get("slow_memory"))
    window = int(cfg.get("rate_warmup")) + int(cfg.get("rate_window"))
    found = analyze(index.records("job_event"), {e["node"] for e in entries}, fsutil.now(), days,
                    index.records("node_clear"), window, index.records("host_event"))
    topo = topology()
    for row in (*entries, *found["suspects"], *found["cleared"]):
        row["leaf"], row["fabric"] = topo.get(row["node"], ("", ""))
    size: dict[str, int] = {}
    for leaf, _ in topo.values():
        size[leaf] = size.get(leaf, 0) + 1
    leaves: dict[str, list[str]] = {}
    for row in (*entries, *found["suspects"]):
        if row["leaf"]:
            leaves.setdefault(row["leaf"], []).append(row["node"])
    excl = {e["node"] for e in entries}
    return {
        "excluded": entries,
        "excluded_error": error,
        "suspects": found["suspects"],
        "cleared": found["cleared"],
        "suspect_days": days,
        "leaves": [{"leaf": k, "size": size[k], "excluded": sum(n in excl for n in v),
                    "suspects": sum(n not in excl for n in v), "nodes": v}
                   for k, v in sorted(leaves.items(), key=lambda kv: (-len(kv[1]), kv[0])) if len(v) > 1],
    }


def clear(cfg, names: list[str], by: str, why: str) -> int:
    found = {s["node"]: s["last_id"] for s in report(cfg)["suspects"]}
    unknown = [n for n in names if n not in found]
    if unknown:
        sys.stderr.write(f"mdwatch nodes: not a suspect: {' '.join(unknown)}\n")
        return 2
    journal = Journal(cfg.home, str(cfg.get("hostname")))
    for node in dict.fromkeys(names):
        journal.append("node_clear", {"node": node, "by": by, "why": why, "upto": found[node]})
    return 0
