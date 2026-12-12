import json
import sys
from datetime import datetime

from . import __version__, attention, campaigns, fsutil, jobs, lease, nodes
from .collector import beat_time
from .index import open_index

_USAGE = "usage: mdwatch top [--once] [--json]\n"


def _hosts(cfg, now: int) -> list[dict]:
    out = []
    for path in sorted((cfg.home / "hosts").glob("*")):
        if path.is_file() and not path.name.endswith(".alerted") and not path.name.startswith("."):
            out.append({"host": path.name, "age_min": (now - beat_time(path)) // 60})
    return out


def health(cfg, now: int) -> dict:
    cur = lease.read_lease(cfg.home)
    held = None if cur is None else {"host": cur.host, "epoch": cur.epoch, "expires_in": cur.expires - now}
    hosts = _hosts(cfg, now)
    stale = int(cfg.get("host_stale"))
    silent = [h["host"] for h in hosts if h["age_min"] > stale]
    beating = any(h["age_min"] <= stale for h in hosts)
    return {"lease": held, "hosts": hosts, "silent": silent,
            "collector_ok": held is not None and held["expires_in"] > 0 and beating}


def _silent_detail(h: dict) -> str:
    if h["lease"] is None:
        return "no collector lease"
    if h["lease"]["expires_in"] <= 0:
        return f"lease of {h['lease']['host']} expired {-h['lease']['expires_in'] // 60} min ago"
    return "no host heartbeat within host_stale"


def snapshot(cfg) -> dict:
    now = fsutil.now()
    index = open_index(cfg)
    h = health(cfg, now)
    found = attention.load(cfg, now=now)
    if not h["collector_ok"]:
        found.insert(0, {
            "id": "collector", "jobid": None, "state": "COLLECTOR_SILENT", "first_ts": "", "last_ts": "",
            "last_id": "", "count": 1, "name": _silent_detail(h), "workdir": "", "open": True,
            "escalated": True, "closed_by": None})
    all_jobs = jobs.summarize(index.records("job_event"))
    chosen = campaigns.load_all(cfg.home)
    other: dict[str, int] = {}
    for job in all_jobs.values():
        if not any(campaigns.member(c, job) for c in chosen):
            other[job.phase] = other.get(job.phase, 0) + 1
    return {
        "version": __version__, "generated": fsutil.iso(now),
        "settings": {k: int(cfg.get(k)) for k in ("attention_timeout", "attention_days", "slow_memory")},
        "health": h, "attention": found,
        "campaigns": [campaigns.summary(c, all_jobs) for c in chosen],
        "other_jobs": other, "nodes": nodes.report(cfg, index), "agents": [],
    }


def _counts(counts: dict[str, int]) -> str:
    order = sorted(counts, key=lambda p: (p not in ("RUNNING", "PENDING"), p == "FINISHED", p))
    return "  ".join(f"{p.lower()} {counts[p]}" for p in order)


def _local(ts: str) -> datetime | None:
    try:
        return datetime.fromisoformat(ts).astimezone()
    except ValueError:
        return None


def _since(ts: str, today: str) -> str:
    when = _local(ts)
    if when is None:
        return ts
    return when.strftime("%H:%M") if when.strftime("%Y-%m-%d") == today else when.strftime("%m-%d %H:%M")


def render(snap: dict) -> str:
    s, h = snap["settings"], snap["health"]
    lines = []
    now = _local(snap["generated"])
    stamp = now.strftime("%Y-%m-%d %H:%M") if now else snap["generated"]
    lease_info = h["lease"]
    if h["collector_ok"]:
        collector = f"collector {lease_info['host']} ok (lease {lease_info['expires_in'] // 60} min)"
    else:
        collector = f"collector SILENT ({_silent_detail(h)})"
    hosts = " ".join(x["host"] for x in h["hosts"]) or "none"
    lines.append(f"mdwatch {snap['version']}  {stamp}  {collector}  hosts {hosts}")
    lines.append(f"ATTENTION (open; escalated after {s['attention_timeout']} min; last {s['attention_days']} days)")
    today = stamp[:10]
    for i in snap["attention"]:
        label = i["state"] if i["id"] == "collector" else i["id"]
        since = f"  since {_since(i['first_ts'], today)}" if i["first_ts"] else ""
        lines.append(f"  {label}  {i['name']}{since}  x{i['count']}{'  ESCALATED' if i['escalated'] else ''}")
    if not snap["attention"]:
        lines.append("  none")
    lines.append("CAMPAIGNS")
    for c in snap["campaigns"]:
        lines.append(f"  {c['name']}  {_counts(c['counts']) or 'no jobs'}")
        for j in c["jobs"]:
            if j["phase"] == "RUNNING" and j["rate"] is not None:
                exp = "" if j["expected_rate"] is None else f"/{j['expected_rate']:g}"
                lines.append(f"    {j['jobid']} RUNNING SLOW {j['rate']:g}{exp} steps/s")
    if snap["other_jobs"]:
        lines.append(f"  other jobs  {_counts(snap['other_jobs'])}")
    if not snap["campaigns"] and not snap["other_jobs"]:
        lines.append("  none")
    n = snap["nodes"]
    due = sum(1 for e in n["excluded"] if e["status"] == "due")
    lines.append(f"NODES  excluded {len(n['excluded'])} ({due} due)  "
                 f"suspects {len(n['suspects'])} (last {s['slow_memory']} days)")
    if n["excluded_error"]:
        lines.append(f"  warning: {n['excluded_error']}")
    for x in n["suspects"]:
        lines.append(f"  suspect {x['node']}  jobs {' '.join(x['jobs'])}")
    lines.append("AGENTS  none (phase 5)")
    return "\n".join(lines) + "\n"


def cmd_top(cfg, args) -> int:
    rest = list(args.args)
    if [a for a in rest if a not in ("--once", "--json")]:
        sys.stderr.write(_USAGE)
        return 2
    snap = snapshot(cfg)
    sys.stdout.write(json.dumps(snap) + "\n" if "--json" in rest else render(snap))
    return 0
