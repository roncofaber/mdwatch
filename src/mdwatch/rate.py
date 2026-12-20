import os
import re
import statistics
from pathlib import Path
from typing import TYPE_CHECKING

from . import fsutil
from .checks import Ctx, announce, check_output
from .config import Config
from .slurm import (
    QueueRow,
    expand_nodes,
    fabric_of,
    leaf_summary,
    leaves_of,
    to_seconds,
)
from .tags import tag_set, tag_value, tags_str
from .warnlog import warn_once

if TYPE_CHECKING:
    from .collector import CollectorState, JobState

_NAME = re.compile(r"[A-Za-z0-9_-]+")
_KV = re.compile(r"[a-z][a-z0-9_]*=")
_NUM = re.compile(r"[0-9]+(\.[0-9]+)?")


def rate_for(tags: list[str], partition: str) -> str:
    """The rate= value for PARTITION: a plain number holds everywhere; PART:N/PART:N... holds only on those."""
    value = tag_value(tags, "rate")
    if ":" not in value:
        return value
    for item in value.split("/"):
        part, _, n = item.partition(":")
        if part == partition:
            return n
    return ""


def job_probe(tags: list[str]) -> str:
    p = tag_value(tags, "probe")
    if not p and (tag_set(tags, "lammps") or tag_set(tags, "target") or tag_value(tags, "rate")
                  or tag_value(tags, "target") or tag_value(tags, "peer")):
        p = "lammps"
    return p


def probe_path(cfg: Config, name: str) -> Path | None:
    if not _NAME.fullmatch(name):
        return None
    for d in cfg.probe_dirs:
        p = d / name
        if p.is_file() and os.access(p, os.X_OK):
            return p
    return None


def run_probe(cfg: Config, name: str, mode: str, dirs: list[str], env: dict[str, str]) -> list[tuple[str, str]]:
    path = probe_path(cfg, name)
    if path is None:
        looked = " and ".join(str(d) for d in cfg.probe_dirs)
        warn_once(cfg, f"unknown probe '{name}' (looked in {looked})")
        return []
    full = {**os.environ, **env, "MDWATCH_SCAN_DEPTH": str(cfg.get("stall_depth"))}
    try:
        code, stdout, _ = fsutil.run_bounded([str(path), mode, *dirs], int(cfg.get("probe_timeout")), env=full)
    except OSError:
        return []
    lines = stdout.splitlines()
    if code is None and lines and not stdout.endswith("\n"):
        lines.pop()
    pairs = [tuple(ln.split("=", 1)) for ln in lines if _KV.match(ln)]
    return pairs[:50]


def slow_nodes_before(st: "CollectorState", jobid: str, nodelist: str, now: int, days: int) -> str:
    if not nodelist or nodelist == "(null)":
        return ""
    current = set(expand_nodes(nodelist))
    keep = now - days * 86400
    found = ""
    for t, other, nodes in st.slow_nodesets:
        if t < keep or other == jobid or not nodes:
            continue
        hit = sum(1 for n in nodes if n in current)
        if hit == len(nodes) or (hit == len(current) and len(current) > 1):
            found = other
    return found


def remember_slow_nodes(st: "CollectorState", jobid: str, nodelist: str, now: int, days: int) -> None:
    if not nodelist or nodelist == "(null)":
        return
    keep = now - days * 86400
    st.slow_nodesets[:] = [e for e in st.slow_nodesets if e[0] >= keep]
    st.slow_nodesets.append((now, jobid, expand_nodes(nodelist)))


def _suspects(setting: str, jobid: str, timeout: int) -> tuple[str, str, str]:
    suspects, error = check_output(setting, jobid, timeout)
    if suspects is None:
        return "", f"; node check failed ({error})" if error else "", error
    note = "" if suspects else "; node check found no suspect (interconnect or the node set as a whole?)"
    return suspects, note, ""


def healthy(cfg: Config, st: "CollectorState", workdir: str, partition: str) -> float | None:
    """Median of the healthy windows remembered for WORKDIR on PARTITION, once there are rate_baseline of them."""
    b = st.baselines.get(f"{workdir}|{partition}")
    if b is None or len(b["rates"]) < int(cfg.get("rate_baseline")):
        return None
    return statistics.median(b["rates"])


def learn_rate(cfg: Config, st: "CollectorState", workdir: str, partition: str, peer: str, rate: float, now: int) -> None:
    """Remember a window as healthy unless it is more than cluster_drop percent below the healthy rate so far."""
    b = st.baselines.setdefault(f"{workdir}|{partition}", {"rates": [], "seen": now, "peer": peer})
    b["seen"], b["peer"] = now, peer or b.get("peer", "")
    base = healthy(cfg, st, workdir, partition)
    if base is None or rate >= base * (100 - int(cfg.get("cluster_drop"))) / 100:
        b["rates"] = [*b["rates"], rate][-int(cfg.get("healthy_samples")):]


def _measured(ctx: Ctx) -> list[tuple[QueueRow, float, float]]:
    """Running jobs with a fresh rate and a healthy rate: (row, rate, healthy)."""
    fresh = ctx.now - 2 * int(ctx.cfg.get("rate_window")) * 60
    out = []
    for row in ctx.queue:
        js = ctx.st.jobs.get(row.jobid)
        if js is None or js.state != "RUNNING" or js.last_rate is None or js.last_rate[1] < fresh:
            continue
        base = healthy(ctx.cfg, ctx.st, row.workdir, row.partition)
        if base:
            out.append((row, js.last_rate[0], base))
    return out


def cause_of(ctx: Ctx, row: QueueRow, suspects: str = "") -> str:
    """node when slow_check names suspects (they explain the job even during a spell, so moving it helps); site or
    fabric when the job's fabric is in a slow spell; node when the other measured jobs on its fabric run at their
    healthy rate; else unknown."""
    if suspects:
        return "node"
    fab = fabric_of(row.node, row.partition)
    if fab in ctx.st.cluster_slow:
        return "site" if len(ctx.st.cluster_slow) > 1 else "fabric"
    cut = (100 - int(ctx.cfg.get("cluster_drop"))) / 100
    others = [r / b for o, r, b in _measured(ctx) if o.jobid != row.jobid and fabric_of(o.node, o.partition) == fab]
    return "node" if others and min(others) >= cut else "unknown"


def _slurm_errors(cfg: Config, now: int, minutes: int = 60) -> int:
    since = fsutil.iso(now - minutes * 60)
    try:
        lines = (cfg.home / "logs" / "slurm_errors.log").read_text(errors="replace").splitlines()[-2000:]
    except OSError:
        return 0
    return sum(1 for ln in lines if ln[:20] >= since)


def check_cluster(ctx: Ctx) -> None:
    """Fabric verdicts: a fabric is slow when at least cluster_slow_jobs jobs are measured on it, cluster_slow_share
    percent of them run more than cluster_drop percent below their healthy rate, and so does their median, for
    slow_windows windows in a row. A leaf is named when every slowed job uses it and no other job there does; two slow
    fabrics at once make a site verdict."""
    cfg, st, now = ctx.cfg, ctx.st, ctx.now
    need = int(cfg.get("cluster_slow_jobs"))
    if need <= 0:
        return
    drop, share = int(cfg.get("cluster_drop")), int(cfg.get("cluster_slow_share"))
    cut = (100 - drop) / 100
    by_fab: dict[str, list[tuple[QueueRow, float, float]]] = {}
    for m in _measured(ctx):
        by_fab.setdefault(fabric_of(m[0].node, m[0].partition), []).append(m)
    confirmed: list[str] = []
    detail: dict[str, tuple[list, list]] = {}
    for fab, jobs in by_fab.items():
        ratios = [r / b for _, r, b in jobs]
        down = [m for m in jobs if m[1] / m[2] < cut]
        low = len(jobs) >= need and 100 * len(down) >= share * len(jobs) and statistics.median(ratios) < cut
        window = max(st.jobs[m[0].jobid].last_rate[1] for m in jobs)
        if not low:
            st.fabric_low.pop(fab, None)
        else:
            count, seen = st.fabric_low.get(fab, [0, 0])
            if seen != window:
                st.fabric_low[fab] = [count + 1, window]
        if fab in st.fabric_low and st.fabric_low[fab][0] >= int(cfg.get("slow_windows")):
            confirmed.append(fab)
            detail[fab] = (jobs, down)
    for fab in list(st.fabric_low):
        if fab not in by_fab:
            del st.fabric_low[fab]
    confirmed.sort()
    if confirmed == st.cluster_slow:
        return
    ctx.check_lease()
    added = [f for f in confirmed if f not in st.cluster_slow]
    st.cluster_slow = confirmed
    if not confirmed:
        ctx.emit.host_event("cluster", "CLUSTER_RECOVERED")
        ctx.emit.notify_host("CLUSTER_RECOVERED", "slowdown over: no fabric has most of its measured jobs "
                             f"more than {drop}% below their healthy rate")
        return
    if not added:
        return
    jobs_all = [m for f in confirmed for m in detail[f][0]]
    down_all = [m for f in confirmed for m in detail[f][1]]
    scope, leaf = ("site" if len(confirmed) > 1 else "fabric"), ""
    if scope == "fabric":
        sets = [leaves_of(m[0].node) for m in down_all]
        common = set.intersection(*sets) if sets and all(sets) else set()
        up = set().union(*(leaves_of(m[0].node) for m in jobs_all if m not in down_all))
        if len(common - up) == 1:
            scope, leaf = "leaf", next(iter(common - up))
    rates = ", ".join(f"{m[0].jobid} ({m[0].partition or '?'}) {m[1]:.2f}/{m[2]:.2f}" for m in jobs_all)
    errors = _slurm_errors(cfg, now)
    ctx.emit.host_event("cluster", "CLUSTER_SLOW", {
        "scope": scope, "fabrics": ",".join(confirmed), "leaf": leaf, "jobs": ",".join(m[0].jobid for m in down_all),
        "partitions": ",".join(sorted({m[0].partition for m in down_all if m[0].partition})), "drop": str(drop),
        "rates": rates, "slurm_errors": str(errors)})
    where = {"site": f"fabrics {', '.join(confirmed)} at once (site-wide)", "leaf": f"leaf {leaf} of {confirmed[0]}",
             "fabric": f"fabric {confirmed[0]}"}[scope]
    ctx.emit.notify_host("CLUSTER_SLOW", f"{len(down_all)} of {len(jobs_all)} measured jobs on {where} run more than "
                         f"{drop}% below their healthy rate (steps/s now/healthy): {rates}"
                         f"{f'; {errors} failed SLURM commands in the last hour' if errors else ''}. Their SLOW events "
                         "carry cause=" + ("site" if scope == "site" else "fabric") + " and mark no node suspect.")


def _sustained(js: "JobState", kind: str, low: bool, window: int, need: int) -> bool:
    """True once the rate measured in `need` consecutive windows was low; a window is counted once."""
    if not low:
        js.low.pop(kind, None)
        js.low.pop(f"{kind}_rate", None)
        return False
    count, seen = js.low.get(kind, [0, 0])
    if seen != window:
        count += 1
        js.low[kind] = [count, window]
    return count >= need


def _healthy_reference(cfg: Config, st: "CollectorState", name: str, part: str,
                       row: QueueRow) -> tuple[float, str, str] | None:
    """The job's own healthy rate, unless it is more than peer_drop percent below the slowest healthy rate of the
    other NAME workdirs on PART (then it was learned on bad nodes and that slowest rate is used): a replica that is a
    bit slower by nature is not flagged, one slow from its first window still is."""
    own = healthy(cfg, st, row.workdir, part)
    others = []
    for key, b in st.baselines.items():
        workdir, _, p = key.rpartition("|")
        if p == part and workdir != row.workdir and b.get("peer") == name:
            h = healthy(cfg, st, workdir, part)
            if h:
                others.append(h)
    floor = min(others) if others else None
    if own is None and floor is None:
        return None
    if floor is None or (own is not None and own >= floor * (100 - int(cfg.get("peer_drop"))) / 100):
        return own, f"its own healthy rate on {part or '?'}", row.jobid
    return floor, f"the slowest healthy {name} replica on {part or '?'}", ""


def _peer_reference(st: "CollectorState", name: str, part: str, members: list, keep: int) -> tuple[float, str, str]:
    """Rate a peer=NAME job on PART is held to, and what it is: the fastest running peer there or the best rate
    remembered for NAME on PART; with neither, the slowest of the best rates on the other partitions."""
    best_row, best = max(members, key=lambda m: m[1].last_rate[0])
    top, src = best.last_rate[0], f"peer {best_row.jobid} on {best_row.node}"
    mem = st.peer_rates.get(f"{name}|{part}")
    if mem is not None and mem[1] >= keep and mem[0] > top:
        top, src = mem[0], f"the best {name} rate seen on {part or '?'} ({mem[2]})"
    if len(members) > 1 or mem is not None:
        return top, src, best_row.jobid if src.startswith("peer") else mem[2]
    others = [(r, k.split("|", 1)[1], j) for k, (r, t, j) in st.peer_rates.items()
              if k.startswith(f"{name}|") and k != f"{name}|{part}" and t >= keep]
    if not others:
        return 0.0, "", ""
    r, other, j = min(others)
    return r, f"every other partition's best (slowest: {other}, job {j})", j


def check_peers(ctx: Ctx) -> None:
    cfg, st, now = ctx.cfg, ctx.st, ctx.now
    drop = int(cfg.get("peer_drop"))
    if drop <= 0:
        return
    fresh = now - 2 * int(cfg.get("rate_window")) * 60
    keep = now - int(cfg.get("slow_memory")) * 86400
    groups: dict[tuple[str, str], list[tuple[QueueRow, JobState]]] = {}
    for row in ctx.queue:
        js = st.jobs.get(row.jobid)
        if js is None or js.state != "RUNNING" or js.last_rate is None or js.last_rate[1] < fresh:
            continue
        name = tag_value(js.tags, "peer")
        if name:
            groups.setdefault((name, row.partition), []).append((row, js))
    for (name, part), members in groups.items():
        fallback = _peer_reference(st, name, part, members, keep)
        for row, js in members:
            rate = js.last_rate[0]
            top, src, ref_job = _healthy_reference(cfg, st, name, part, row) or fallback
            low = top > 0 and rate < top * (100 - drop) / 100
            if not low:
                js.flags.discard("peerslow")
            if not _sustained(js, "peer", low, js.last_rate[1], int(cfg.get("slow_windows"))):
                continue
            alerted = js.low.get("peer_rate", [0, 0])[0] / 100
            worse = alerted > 0 and rate < alerted * (100 - drop) / 100
            if ("peerslow" in js.flags or js.slow_at is not None) and not worse:
                continue
            ctx.check_lease()
            suspects, checked, check_error = _suspects(str(cfg.get("slow_check")), row.jobid, int(cfg.get("check_timeout")))
            cause = cause_of(ctx, row, suspects)
            cluster = cause in ("fabric", "site")
            if not cluster:
                remember_slow_nodes(st, row.jobid, row.node, now, int(cfg.get("slow_memory")))
            if cluster:
                checked += f"; during a {cause} slowdown (CLUSTER_SLOW)"
            announce(ctx, row.jobid, js, row.name, "SLOW", {
                "node": row.node, "leaves": leaf_summary(row.node), "elapsed": row.elapsed, "rate": f"{rate:.2f}",
                "expected_rate": f"{top:.2f}",
                "severe": "0", "repeat": str(int(worse)), "suspect_nodes": suspects, "check_error": check_error, "cluster_slow": str(int(cluster)),
                "cause": cause, "peer": name, "peer_job": ref_job, "peer_ref": src,
                "workdir": row.workdir, "tags": tags_str(js.tags)})
            ctx.emit.notify(row.jobid, row.name, "SLOW",
                            f"on {row.node}: {rate:.2f} steps/s{f', down from {alerted:.2f} at the last SLOW' if worse else ''}, "
                            f"more than {drop}% below {top:.2f}, {src} "
                            f"(peer={name}){'; suspects: ' + suspects if suspects else ''}{checked}", js.tags)
            js.state = "RUNNING"
            js.flags.add("peerslow")
            js.slow_at = now
            js.low["peer_rate"] = [round(rate * 100), now]
    for (name, part), members in groups.items():
        for row, js in members:
            key, rate = f"{name}|{part}", js.last_rate[0]
            mem = st.peer_rates.get(key)
            if "peerslow" not in js.flags and (mem is None or mem[1] < keep or rate > mem[0]):
                st.peer_rates[key] = [rate, now, row.jobid]


def check_rate(ctx: Ctx, row: QueueRow, js: "JobState") -> None:
    cfg, now, tags, flags, jobid = ctx.cfg, ctx.now, js.tags, js.flags, row.jobid
    expected = rate_for(tags, row.partition)
    slow_repeat = float(cfg.get("slow_repeat"))
    want_slow = bool(_NUM.fullmatch(expected)) and (
        js.slow_at is None or (slow_repeat > 0 and now - js.slow_at >= slow_repeat * 3600))
    target_tag = tag_value(tags, "target")
    want_target = (tag_set(tags, "target") or bool(target_tag)) and "short" not in flags
    sample = (int(cfg.get("cluster_slow_jobs")) > 0 and (bool(_NUM.fullmatch(expected)) or tag_set(tags, "target")
                                                          or bool(target_tag))) \
        or (int(cfg.get("peer_drop")) > 0 and bool(tag_value(tags, "peer")))
    if not (want_slow or want_target or sample):
        return
    e, limit = to_seconds(row.elapsed), to_seconds(row.limit)
    if e < int(cfg.get("rate_warmup")) * 60:
        return
    before = js.rate
    if before is not None and now - before[1] < int(cfg.get("rate_window")) * 60:
        return
    log = step_s = target = stop_after = ""
    extra: list[tuple[str, str]] = []
    for k, v in run_probe(cfg, job_probe(tags), "progress", [row.workdir, tag_value(tags, "watch")], {}):
        if k == "step":
            step_s = v
        elif k == "log":
            log = v
        else:
            if k == "target":
                target = v
            elif k == "stop_after":
                stop_after = v
            extra.append((k, v))
    if not log or not step_s.isdecimal():
        return
    step = int(step_s)
    js.rate = (log, now, step)
    if before is None or before[0] != log or step <= before[2] or now <= before[1]:
        return
    rate = float(f"{(step - before[2]) / (now - before[1]):.2f}")
    rate_s = f"{rate:.2f}"
    js.last_rate = (rate, now)
    if row.workdir:
        learn_rate(cfg, ctx.st, row.workdir, row.partition, tag_value(tags, "peer"), rate, now)

    def fields(*head: tuple[str, str]) -> dict[str, str]:
        out = dict(head)
        for k, v in extra:
            out.setdefault(k, v)
        return out

    def slow_check() -> None:
        exp = float(expected)
        slow = _sustained(js, "rate", rate < exp * (100 - int(cfg.get("rate_drop"))) / 100, now,
                          int(cfg.get("slow_windows")))
        severe = rate < exp * int(cfg.get("rate_severe")) / 100
        repeat = js.slow_at is not None
        last = ctx.holds.get(f"{jobid}:SLOW")
        if slow and repeat and last is not None and last.get("severe", "0") == str(int(severe)):
            js.slow_at = now
        elif slow:
            ntags = tags + ["notify=urgent"] if severe else tags
            suspects, checked, check_error = _suspects(str(cfg.get("slow_check")), jobid, int(cfg.get("check_timeout")))
            cause = cause_of(ctx, row, suspects)
            cluster = cause in ("fabric", "site")
            if not repeat and not cluster:
                remember_slow_nodes(ctx.st, jobid, row.node, now, int(cfg.get("slow_memory")))
            if cluster:
                checked += f"; during a {cause} slowdown (CLUSTER_SLOW)"
            head = {"node": row.node, "leaves": leaf_summary(row.node), "elapsed": row.elapsed, "rate": rate_s, "expected_rate": expected,
                    "severe": str(int(severe)), "repeat": str(int(repeat)), "suspect_nodes": suspects, "check_error": check_error, "cluster_slow": str(int(cluster)), "cause": cause, "log": log}
            tail = {"workdir": row.workdir, "tags": tags_str(tags)}
            announce(ctx, jobid, js, row.name, "SLOW", {**fields(*head.items()), **tail})
            ctx.emit.notify(jobid, row.name, "SLOW",
                            f"on {row.node}: {rate_s} steps/s, expected {expected}{', still' if repeat else ''}"
                            f"{'; suspects: ' + suspects if suspects else ''}{checked}", ntags)
            js.slow_at = now

    if want_slow:
        ctx.later.append((jobid, slow_check))

    if target_tag.isdecimal():
        target = target_tag
    if want_target and target.isdecimal() and int(target) > step:
        left = limit - e if limit > 0 else None
        if stop_after.isdecimal() and (left is None or int(stop_after) - e < left):
            left = int(stop_after) - e
        if left is not None and left > 0:
            spares = [r for r in ctx.queue if r.state in ("PENDING", "CONFIGURING")
                      and r.workdir == row.workdir and r.jobid != jobid]
            seg = [to_seconds(r.limit) for r in spares]
            if stop_after.isdecimal():
                seg = [min(s, int(stop_after)) if s > 0 else int(stop_after) for s in seg]
            left += sum(seg)
            projected = int(step + rate * left)
            margin = int(cfg.get("target_margin"))
            if rate * left >= (int(target) - step) * (100 + margin) / 100:
                flags.discard("shortonce")
            elif "shortonce" not in flags:
                flags.add("shortonce")
            else:
                needed = str(int((int(target) - step) / rate)) if rate > 0 else ""
                announce(ctx, jobid, js, row.name, "SHORT_OF_TARGET", {
                    **fields(("node", row.node), ("elapsed", row.elapsed), ("timelimit", row.limit),
                             ("step", step_s), ("rate", rate_s), ("projected_step", str(projected)),
                             ("remaining_seconds", str(left)), ("needed_seconds", needed),
                             ("pending_segments", str(len(spares))), ("log", log)),
                    "workdir": row.workdir, "tags": tags_str(tags)})
                ctx.emit.notify(jobid, row.name, "SHORT_OF_TARGET",
                                f"on {row.node}: will stop near step {projected} of {target} at {rate_s} steps/s"
                                f"{f' including {len(spares)} pending segments' if spares else ''}", tags)
                flags.discard("shortonce")
                flags.add("short")
