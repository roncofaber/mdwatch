import sys
from datetime import datetime

from . import fsutil
from .index import open_index
from .jobs import TERMINAL, summarize
from .journal import Journal

PROBLEMS = frozenset({
    "FAILED", "TIMEOUT", "OUT_OF_MEMORY", "NODE_FAIL", "SLOW", "STALLED", "PENDING_TOO_LONG",
    "DEPENDENCY_NEVER_SATISFIED", "BOOT_FAIL", "DEADLINE", "SHORT_OF_TARGET", "HOST_DOWN", "HOST_SLURM_DOWN", "PREEMPTED",
    "CLUSTER_SLOW",
})
_HOST_ENDS = {"HOST_DOWN": "HOST_BACK", "HOST_SLURM_DOWN": "HOST_SLURM_OK", "CLUSTER_SLOW": "CLUSTER_RECOVERED"}
_ENDS_ON_TERMINAL = frozenset({
    "SLOW", "STALLED", "SHORT_OF_TARGET", "PENDING_TOO_LONG", "DEPENDENCY_NEVER_SATISFIED",
})
_ENDS_ON_STARTED = frozenset({"PENDING_TOO_LONG", "DEPENDENCY_NEVER_SATISFIED", "PREEMPTED"})
_ENDS_ON_REQUEUED = frozenset({"PREEMPTED"})


def epoch(ts: str, now: float) -> float:
    try:
        return datetime.fromisoformat(ts).timestamp()
    except ValueError:
        return now


def _covers(a: dict, e: dict, pos: dict[str, int]) -> bool:
    upto = a.get("upto")
    if upto is not None and upto in pos:
        return pos[str(e["id"])] <= pos[upto]
    return str(a.get("ts", "")) >= str(e["ts"])


def _closing_ack(acks: list[dict], item_id: str, evs: list[dict], pos: dict[str, int]) -> dict | None:
    found = [a for a in acks if a.get("item") == item_id and _covers(a, evs[-1], pos)]
    if not found:
        return None
    a = found[-1]
    return {"by": a.get("by", ""), "why": a.get("why", ""), "ts": a.get("ts", "")}


def _resolution(state: str, after: list[dict]) -> dict | None:
    for e in after:
        s = str(e.get("state", ""))
        if state in _ENDS_ON_TERMINAL and s in TERMINAL:
            return {"event": s}
        if state in _ENDS_ON_STARTED and s == "STARTED":
            return {"event": s}
        if state in _ENDS_ON_REQUEUED and s == "REQUEUED":
            return {"event": s}
    return None


def items(events: list[dict], acks: list[dict], now: int, timeout_min: int, days: int,
          include_closed: bool = False, host_events=()) -> list[dict]:
    pos = {str(e["id"]): n for n, e in enumerate(events)}
    pos.update({str(e["id"]): n for n, e in enumerate(host_events)})
    all_jobs = summarize(events)
    finished_in_workdir: dict[tuple[str, str], list[str]] = {}
    for job in all_jobs.values():
        if job.workdir:
            for e in job.events:
                if e.get("state") == "FINISHED":
                    finished_in_workdir.setdefault((job.workdir, job.name), []).append(str(e["ts"]))

    groups: dict[str, list[dict]] = {}
    for e in events:
        if e.get("jobid") is not None and e.get("state") in PROBLEMS:
            groups.setdefault(f"{e['jobid']}:{e['state']}", []).append(e)

    out = []
    for item_id, evs in groups.items():
        jobid, state = str(evs[0]["jobid"]), str(evs[0]["state"])
        job = all_jobs[jobid]
        last_ts = str(evs[-1]["ts"])
        closed_by = _closing_ack(acks, item_id, evs, pos)
        if closed_by is None:
            closed_by = _resolution(state, job.events[job.events.index(evs[-1]) + 1:])
        if closed_by is None and state in TERMINAL and any(
                t > last_ts for t in finished_in_workdir.get((job.workdir, job.name), [])):
            closed_by = {"event": "FINISHED"}
        out.append(_item(item_id, jobid, state, evs, job.name, job.workdir, closed_by, acks,
                         now, timeout_min, pos))

    hosts: dict[str, list[dict]] = {}
    for h in host_events:
        hosts.setdefault(str(h["host_name"]), []).append(h)
    for name, hevs in hosts.items():
        for state, end in _HOST_ENDS.items():
            downs = [e for e in hevs if e.get("state") == state]
            if not downs:
                continue
            item_id = f"cluster:{state}" if state == "CLUSTER_SLOW" else f"host:{name}:{state}"
            ends = [pos[str(e["id"])] for e in hevs if e.get("state") == end]
            last_end = max(ends, default=-1)
            current = [e for e in downs if pos[str(e["id"])] > last_end]
            if current:
                downs = current
            else:
                before = max((p for p in ends if p < pos[str(downs[-1]["id"])]), default=-1)
                downs = [e for e in downs if pos[str(e["id"])] > before]
            closed_by = _closing_ack(acks, item_id, downs, pos)
            if closed_by is None and not current:
                closed_by = {"event": end}
            out.append(_item(item_id, None, state, downs, str(downs[-1].get("jobs", name)) if state ==
                             "CLUSTER_SLOW" else name, "", closed_by, acks, now, timeout_min, pos))

    horizon = now - days * 86400
    out = [i for i in out if epoch(i["last_ts"], now) >= horizon]
    if not include_closed:
        out = [i for i in out if i["open"]]
    out.sort(key=lambda i: (not i["open"], not i["escalated"], i["first_ts"]))
    return out


def _item(item_id, jobid, state, evs, name, workdir, closed_by, acks, now, timeout_min, pos) -> dict:
    mine = [a for a in acks if a.get("item") == item_id]
    covered = [n for n, e in enumerate(evs) if any(_covers(a, e, pos) for a in mine)]
    since = str(evs[covered[-1] + 1]["ts"]) if covered and covered[-1] + 1 < len(evs) \
        else str(evs[0]["ts"])
    is_open = closed_by is None
    return {
        "id": item_id, "jobid": jobid, "state": state,
        "first_ts": str(evs[0]["ts"]), "last_ts": str(evs[-1]["ts"]), "last_id": str(evs[-1]["id"]),
        "count": len(evs), "name": name, "workdir": workdir, "open": is_open,
        "escalated": is_open and now - epoch(since, now) > timeout_min * 60,
        "closed_by": closed_by,
    }


def load(cfg, now: int | None = None, include_closed: bool = False, days: int | None = None):
    index = open_index(cfg)
    return items(
        index.records("job_event"), index.records("ack"),
        fsutil.now() if now is None else now,
        int(cfg.get("attention_timeout")),
        int(cfg.get("attention_days")) if days is None else days,
        include_closed, index.records("host_event"),
    )


def silent_detail(h: dict) -> str:
    if h["lease"] is None:
        return "no collector lease"
    if h["lease"]["expires_in"] <= 0:
        return f"lease of {h['lease']['host']} expired {-h['lease']['expires_in'] // 60} min ago"
    return "no host heartbeat within host_stale"


def load_with_health(cfg, health: dict, now: int | None = None, include_closed: bool = False) -> list[dict]:
    found = load(cfg, now=now, include_closed=include_closed)
    if not health["collector_ok"]:
        found.insert(0, {
            "id": "collector", "jobid": None, "state": "COLLECTOR_SILENT", "first_ts": "", "last_ts": "",
            "last_id": "", "count": 1, "name": silent_detail(health), "workdir": "", "open": True,
            "escalated": True, "closed_by": None})
    return found


def held(index, now: int) -> dict[str, dict]:
    """Items an `ack --until` still holds, mapped to the item's newest event."""
    out: dict[str, dict] = {}
    for a in index.records("ack"):
        until, item = a.get("until"), str(a.get("item", ""))
        jobid, _, state = item.rpartition(":")
        if until is None or not jobid or item.startswith(("host:", "cluster:")):
            continue
        evs = index.records("job_event", jobid=jobid)
        ids = [str(e["id"]) for e in evs]
        upto = str(a.get("upto"))
        if upto not in ids:
            continue
        if until == "resolved":
            if _resolution(state, evs[ids.index(upto) + 1:]) is not None:
                continue
        elif not isinstance(until, int | float) or now >= until:
            continue
        mine = [e for e in evs if e.get("state") == state]
        if mine:
            out[item] = mine[-1]
    return out


def ack(cfg, ids: list[str], by: str, why: str, until: str | int | None = None) -> int:
    if "collector" in ids:
        sys.stderr.write("mdwatch attention: the collector item cannot be acknowledged; "
                         "it closes when a collector holds the lease and hosts beat\n")
        return 2
    known = {i["id"]: i["last_id"] for i in load(cfg, include_closed=True, days=10**6)}
    unknown = [i for i in ids if i not in known]
    if unknown:
        sys.stderr.write(f"mdwatch attention: no such item: {' '.join(unknown)}\n")
        return 2
    journal = Journal(cfg.home, str(cfg.get("hostname")))
    for item_id in dict.fromkeys(ids):
        rec = {"item": item_id, "by": by, "why": why, "upto": known[item_id]}
        if until is not None:
            rec["until"] = until
        journal.append("ack", rec)
    return 0
