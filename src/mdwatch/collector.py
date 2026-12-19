import fcntl
import json
import math
import os
import sys
import tempfile
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from . import attention, fsutil, lease, slurm
from .checks import (
    Ctx,
    LeaseLost,
    _submit_epoch,
    announce,
    check_move,
    check_pending,
    check_running,
)
from .config import TERMINAL_EVENTS, Config
from .emit import Emitter
from .index import Index, open_index
from .journal import Journal
from .rate import check_cluster, check_peers, job_probe, run_probe, slow_nodes_before
from .slurm import (
    canonical_state,
    is_running_state,
    leaf_summary,
    sacct_finished,
    sacct_max_rss,
    sacct_recent,
    squeue_rows,
    to_seconds,
)
from .tags import parse_tags, tag_set, tag_value, tags_str
from .warnlog import warn_at, warn_once

TERMINAL = frozenset(TERMINAL_EVENTS.split())
PENDING_STATES = frozenset({"PENDING", "CONFIGURING"})
RUNNING_STATES = frozenset({"RUNNING", "COMPLETING", "SUSPENDED", "STAGE_OUT", "SIGNALING", "RESIZING"})
PENDING_EVENTS = frozenset({"SUBMITTED", "REQUEUED", "PENDING_TOO_LONG", "DEPENDENCY_NEVER_SATISFIED"})
SPELL_FLAGS = {
    "NEAR_TIMEOUT": "near", "STALLED": "stall", "SHORT_OF_TARGET": "short",
    "DEPENDENCY_NEVER_SATISFIED": "depnever",
}
PROBE_RESERVED = frozenset({"timestamp", "cluster", "user", "jobid", "name", "state", "tags"})


@dataclass
class JobState:
    state: str
    flags: set[str] = field(default_factory=set)
    time: int = 0
    tags: list[str] = field(default_factory=list)
    pend_since: int | None = None
    rate: tuple[str, int, int] | None = None
    slow_at: int | None = None
    pend_at: int | None = None
    paths: tuple[str, str] | None = None
    counts: dict[str, int] = field(default_factory=dict)
    last_rate: tuple[float, int] | None = None
    move_since: int | None = None
    move_at: int | None = None
    moved: tuple[str, str, int] | None = None
    low: dict[str, list[int]] = field(default_factory=dict)


@dataclass
class CollectorState:
    jobs: dict[str, JobState] = field(default_factory=dict)
    last_poll: str | None = None
    slow_nodesets: list[tuple[int, str, list[str]]] = field(default_factory=list)
    alerted_hosts: set[str] = field(default_factory=set)
    cluster_slow: list[str] = field(default_factory=list)
    fabric_low: dict[str, list[int]] = field(default_factory=dict)
    baselines: dict[str, dict] = field(default_factory=dict)
    peer_rates: dict[str, list] = field(default_factory=dict)


def _state_path(home: Path) -> Path:
    return home / "collector" / "state.json"


def _from_json(data: dict) -> CollectorState:
    jobs = {}
    for jid, j in data["jobs"].items():
        rate = j.get("rate")
        paths = j.get("paths")
        jobs[str(jid)] = JobState(
            state=str(j["state"]), flags=set(j.get("flags", [])), time=int(j["time"]),
            tags=[str(t) for t in j.get("tags", [])],
            pend_since=None if j.get("pend_since") is None else int(j["pend_since"]),
            rate=None if rate is None else (str(rate[0]), int(rate[1]), int(rate[2])),
            slow_at=None if j.get("slow_at") is None else int(j["slow_at"]),
            pend_at=None if j.get("pend_at") is None else int(j["pend_at"]),
            paths=None if paths is None else (str(paths[0]), str(paths[1])),
            counts={str(k): int(v) for k, v in j.get("counts", {}).items()},
            last_rate=None if j.get("last_rate") is None else (float(j["last_rate"][0]), int(j["last_rate"][1])),
            move_since=None if j.get("move_since") is None else int(j["move_since"]),
            move_at=None if j.get("move_at") is None else int(j["move_at"]),
            moved=None if j.get("moved") is None else (str(j["moved"][0]), str(j["moved"][1]), int(j["moved"][2])),
            low={str(k): [int(v[0]), int(v[1])] for k, v in j.get("low", {}).items()},
        )
    return CollectorState(
        jobs=jobs,
        last_poll=data.get("last_poll"),
        slow_nodesets=[(int(t), str(j), [str(n) for n in nodes]) for t, j, nodes in data.get("slow_nodesets", [])],
        alerted_hosts={str(h) for h in data.get("alerted_hosts", [])},
        cluster_slow=[str(f) for f in data["cluster_slow"]] if isinstance(data.get("cluster_slow"), list) else [],
        fabric_low={str(k): [int(v[0]), int(v[1])] for k, v in data.get("fabric_low", {}).items()},
        baselines={str(w): {"rates": [float(x) for x in b["rates"]], "seen": int(b["seen"]), "peer": str(b.get("peer", ""))}
                   for w, b in data.get("baselines", {}).items()},
        peer_rates={str(k): [float(v[0]), int(v[1]), str(v[2])] for k, v in data.get("peer_rates", {}).items()},
    )


def _epoch(ts: str) -> int | None:
    try:
        return int(datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC).timestamp())
    except ValueError:
        return None


def _seed(index: Index, now: int, keep_hours: int | None) -> CollectorState:
    st = CollectorState()
    keep = None if keep_hours is None else keep_hours * 3600
    last: dict[str, int] = {}
    for ev in index.events():
        t = _epoch(str(ev.get("timestamp", "")))
        if t is not None:
            last[str(ev.get("jobid"))] = max(last.get(str(ev.get("jobid")), 0), t)
    for jid, state in index.latest_states().items():
        if state in TERMINAL and keep is not None and now - last.get(jid, now) > keep:
            continue
        if state in TERMINAL:
            known = state
        elif state in PENDING_EVENTS:
            known = "PENDING"
        else:
            known = "RUNNING"
        st.jobs[jid] = JobState(state=known, time=now)
    for ev in index.events():
        js = st.jobs.get(str(ev.get("jobid")))
        if js is None:
            continue
        s = str(ev.get("state"))
        js.counts[s] = js.counts.get(s, 0) + 1
        if s in ("STARTED", "REQUEUED"):
            js.flags, js.slow_at, js.pend_at, js.pend_since = set(), None, None, None
        elif s in SPELL_FLAGS:
            js.flags.add(SPELL_FLAGS[s])
        elif s == "SLOW":
            js.slow_at = _epoch(str(ev.get("timestamp", "")))
        elif s == "PENDING_TOO_LONG":
            js.pend_at = _epoch(str(ev.get("timestamp", "")))
        if js.state == "PENDING" and js.pend_since is None and s in PENDING_EVENTS:
            js.pend_since = _submit_epoch(str(ev.get("submitted", ""))) or _epoch(str(ev.get("timestamp", "")))
    return st


def load_state(home: Path, index: Index, keep_hours: int | None = None) -> CollectorState:
    path = _state_path(home)
    try:
        return _from_json(json.loads(path.read_text()))
    except FileNotFoundError:
        pass
    except (OSError, ValueError, KeyError, TypeError, AttributeError, IndexError):
        bad = path.with_name(f"{path.name}.bad-{fsutil.now()}")
        try:
            path.replace(bad)
        except OSError:
            pass
        warn_at(home, f"collector state {path} is unreadable; kept as {bad.name}, reseeded from the journal")
    return _seed(index, fsutil.now(), keep_hours)


def save_state(home: Path, st: CollectorState) -> None:
    data = {
        "jobs": {
            jid: {
                "state": j.state, "flags": sorted(j.flags), "time": j.time, "tags": j.tags,
                "pend_since": j.pend_since, "rate": j.rate, "slow_at": j.slow_at,
                "pend_at": j.pend_at,
                "paths": j.paths, "counts": j.counts, "last_rate": j.last_rate,
                "move_since": j.move_since, "move_at": j.move_at, "moved": j.moved, "low": j.low,
            }
            for jid, j in st.jobs.items()
        },
        "last_poll": st.last_poll,
        "slow_nodesets": st.slow_nodesets,
        "alerted_hosts": sorted(st.alerted_hosts),
        "cluster_slow": st.cluster_slow,
        "fabric_low": st.fabric_low,
        "baselines": st.baselines,
        "peer_rates": st.peer_rates,
    }
    fsutil.atomic_write(_state_path(home), json.dumps(data, indent=1) + "\n")


class _Busy(Exception):
    pass


def _lock(cfg: Config) -> int | None:
    candidates = [cfg.index_path.parent / "watch.lock",
                  Path(tempfile.gettempdir()) / f"mdwatch-{os.getuid()}-watch.lock"]
    for path in candidates:
        try:
            path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        except OSError:
            continue
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            raise _Busy from None
        return fd
    warn_once(cfg, "no watch.lock could be opened; this pass runs without the local lock")
    return None


def _local(epoch: int) -> str:
    return datetime.fromtimestamp(epoch).strftime("%Y-%m-%dT%H:%M:%S")


def _heartbeat(cfg: Config, now: int) -> None:
    fsutil.atomic_write(cfg.home / "hosts" / str(cfg.get("hostname")), f"{now}\n")


def beat_time(path: Path) -> int:
    try:
        return int(path.read_text().strip())
    except (OSError, ValueError):
        try:
            return int(path.stat().st_mtime)
        except OSError:
            return 0


def _check_hosts(cfg: Config, st: CollectorState, emit: Emitter, now: int) -> None:
    stale = int(cfg.get("host_stale"))
    me = str(cfg.get("hostname"))
    if stale <= 0:
        return
    for path in sorted((cfg.home / "hosts").glob("*")):
        h = path.name
        if not path.is_file() or h == me or h.startswith("."):
            continue
        age = now - beat_time(path)
        if age > 7 * 86400:
            path.unlink(missing_ok=True)
            st.alerted_hosts.discard(h)
        elif age >= stale * 60:
            if h in st.alerted_hosts:
                continue
            st.alerted_hosts.add(h)
            mins = age // 60
            warn_once(cfg, f"host {h}: no watch pass for {mins} min (login node down or rebooted, or its timer stopped)")
            emit.host_event(h, "HOST_DOWN")
            emit.notify_host("HOST_DOWN", f"mdwatch stopped on {h} {mins} min ago: node down or rebooted, "
                             f"or its timer stopped. Jobs are still watched from {me}.")
        elif h in st.alerted_hosts:
            st.alerted_hosts.discard(h)
            emit.host_event(h, "HOST_BACK")
            emit.notify_host("HOST_BACK", f"mdwatch is running again on {h}")
    failing = {p.name.removeprefix(".slurm-"): p for p in (cfg.home / "hosts").glob(".slurm-*")}
    for h, path in failing.items():
        key = f"slurm:{h}"
        if key in st.alerted_hosts or now - beat_time(cfg.home / "hosts" / h) >= stale * 60:
            continue
        st.alerted_hosts.add(key)
        why = path.read_text(errors="replace").strip().partition(" ")[2] if path.is_file() else ""
        emit.host_event(h, "HOST_SLURM_DOWN")
        emit.notify_host("HOST_SLURM_DOWN", f"SLURM commands fail on {h} ({why}); it gave up the lease. "
                         f"Jobs are watched from {me}.")
    for key in [k for k in st.alerted_hosts if k.startswith("slurm:") and k[6:] not in failing]:
        st.alerted_hosts.discard(key)
        emit.host_event(key[6:], "HOST_SLURM_OK")
        emit.notify_host("HOST_SLURM_OK", f"SLURM commands work again on {key[6:]}")


def _iec(n: int) -> str:
    if n < 1024:
        return str(n)
    v, unit = float(n), -1
    while v >= 1024 and unit < 5:
        v /= 1024
        unit += 1
    r = math.ceil(v * 10) / 10 if v < 10 else math.ceil(v)
    return (f"{r:.1f}" if r < 10 else str(int(r))) + "KMGTPE"[unit]


def _intent(cfg: Config, jobid: str) -> str:
    try:
        text = (cfg.home / "intent" / jobid).read_text(errors="replace").splitlines()[0]
    except (OSError, IndexError):
        return ""
    return text.partition("|")[2] if "|" in text else text


def _guarded(ctx: Ctx, jobid: str, fn, *args) -> None:
    ctx.new_job()
    try:
        fn(*args)
    except LeaseLost:
        raise
    except Exception as e:  # noqa: BLE001
        warn_once(ctx.cfg, f"job {jobid}: check failed: {type(e).__name__}: {e}")


def _handle_queue(ctx: Ctx, seen: set[str]) -> None:
    ctx.queue = squeue_rows(ctx.cfg)
    for row in ctx.queue:
        jobid = row.jobid
        if not jobid or "[" in jobid:
            continue
        seen.add(jobid)
        _guarded(ctx, jobid, _queue_job, ctx, row)


def _queue_job(ctx: Ctx, row) -> None:
    cfg, st, now = ctx.cfg, ctx.st, ctx.now
    jobid = row.jobid
    tags = parse_tags(row.comment)
    if tag_set(tags, "off"):
        return
    js = st.jobs.get(jobid)
    prev = js.state if js else None
    if js is None:
        js = st.jobs[jobid] = JobState(state="", time=now)
    js.tags = tags
    state = row.state
    if state in PENDING_STATES:
        if not prev:
            announce(ctx, jobid, js, row.name, "SUBMITTED",
                      {"workdir": row.workdir, "timelimit": row.limit, "tags": tags_str(tags)})
            ctx.emit.notify(jobid, row.name, "SUBMITTED", "", tags)
        elif prev == "RUNNING":
            announce(ctx, jobid, js, row.name, "REQUEUED", {"workdir": row.workdir, "tags": tags_str(tags)})
            ctx.emit.notify(jobid, row.name, "REQUEUED", "", tags)
            js.flags, js.pend_since, js.rate, js.slow_at, js.pend_at = set(), None, None, None, None
            js.last_rate = None
        state = "PENDING"
        js.state = state
        check_pending(ctx, row, js, prev)
        check_move(ctx, row, js)
    elif state in RUNNING_STATES:
        if not prev or prev == "PENDING":
            before = slow_nodes_before(st, jobid, row.node, now, int(cfg.get("slow_memory")))
            announce(ctx, jobid, js, row.name, "STARTED", {
                "node": row.node, "leaves": leaf_summary(row.node), "timelimit": row.limit, "workdir": row.workdir,
                "slow_nodes_of": before, "tags": tags_str(tags)})
            detail = f"on {row.node}" + (f"; same nodes as SLOW job {before}" if before else "")
            ctx.emit.notify(jobid, row.name, "STARTED", detail, tags + (["notify=high"] if before else []))
        state = "RUNNING"
        js.state = state
        js.pend_at = None
        check_running(ctx, row, js)
    js.state = state
    js.time = now


def _finish_jobs(ctx: Ctx, ids: list[str], seen: set[str]) -> None:
    cfg = ctx.cfg
    if not ids:
        return
    rss = sacct_max_rss(cfg, ids)
    for row in sacct_finished(cfg, ids):
        _guarded(ctx, row.jobid, _finish_job, ctx, row, rss, seen)


def _finish_job(ctx: Ctx, row, rss: dict, seen: set[str]) -> None:
    cfg, st, now = ctx.cfg, ctx.st, ctx.now
    jobid = row.jobid
    words = row.state.split()
    state = canonical_state(words[0]) if words else ""
    if jobid in seen or not state or is_running_state(state):
        return
    known = st.jobs.get(jobid)
    if known and known.state in TERMINAL:
        return
    tags = (known.tags if known else []) or parse_tags(row.comment)
    if tag_set(tags, "off"):
        return
    e, c, limit = to_seconds(row.elapsed), to_seconds(row.totalcpu), to_seconds(row.limit)
    cpu_eff = f"{c * 100 // (e * int(row.ncpus))}%" if row.ncpus.isdecimal() and e > 0 and int(row.ncpus) > 0 else ""
    time_used = f"{e * 100 // limit}%" if limit > 0 else ""
    mem = _iec(rss[jobid]) if rss.get(jobid, 0) > 0 else ""
    final: dict[str, str] = {}
    probe = job_probe(tags)
    if probe:
        env = {"MDWATCH_JOB_ID": jobid, "MDWATCH_JOB_STATE": state,
               "MDWATCH_JOB_STDOUT": row.stdout, "MDWATCH_JOB_STDERR": row.stderr}
        for k, v in run_probe(cfg, probe, "final", [row.workdir, tag_value(tags, "watch")], env):
            if k not in PROBE_RESERVED:
                final[k] = v
    why = _intent(cfg, jobid) if state == "CANCELLED" else ""
    js = known or JobState(state="", time=now)
    announce(ctx, jobid, js, row.name, state, {
        "exitcode": row.exitcode, "node": row.node, "elapsed": row.elapsed, "timelimit": row.limit,
        "time_used": time_used, "cpus": row.ncpus, "cpu_efficiency": cpu_eff, "max_rss": mem,
        "req_mem": row.reqmem, "workdir": row.workdir, "stdout": row.stdout, "stderr": row.stderr,
        "cancel_reason": why, **final, "tags": tags_str(tags)})
    detail = f"after {row.elapsed}" + (f" (exit {row.exitcode})" if row.exitcode else "") \
        + (f" (requested: {why})" if why else "")
    ctx.emit.notify(jobid, row.name, state, detail, tags)
    js.state, js.time, js.tags = state, now, tags
    st.jobs[jobid] = js


def _gone_jobs(cfg: Config, st: CollectorState, seen: set[str], now: int) -> list[str]:
    gone = [j for j, js in st.jobs.items() if j not in seen and js.state not in TERMINAL]
    recent = sacct_recent(cfg, st.last_poll or _local(now - 600))
    if recent is not None:
        st.last_poll = _local(now)
    for jobid, state in recent or []:
        if jobid in seen or jobid in st.jobs or jobid in gone:
            continue
        words = state.split()
        if not words or not is_running_state(words[0]):
            gone.append(jobid)
    return gone


def _prune(cfg: Config, st: CollectorState, now: int) -> None:
    keep = int(cfg.get("keep_hours")) * 3600
    for jobid in [j for j, js in st.jobs.items() if now - js.time > keep]:
        del st.jobs[jobid]
        (cfg.home / "intent" / jobid).unlink(missing_ok=True)
    memory = now - int(cfg.get("slow_memory")) * 86400
    for workdir in [w for w, b in st.baselines.items() if b["seen"] < memory]:
        del st.baselines[workdir]
    for key in [k for k, v in st.peer_rates.items() if v[1] < memory]:
        del st.peer_rates[key]
    cutoff = now - int(cfg.get("event_days")) * 86400
    for path in (cfg.home / "events").glob("*.json"):
        try:
            if path.stat().st_mtime < cutoff:
                path.unlink()
        except OSError:
            pass


def _log_slurm_failures(cfg: Config) -> None:
    if not slurm.FAILURES:
        return
    lines = "".join(f"{fsutil.iso(int(t))} {cfg.get('hostname')} {cmd} {why}\n" for t, cmd, why in slurm.FAILURES)
    slurm.FAILURES.clear()
    log = cfg.home / "logs" / "slurm_errors.log"
    try:
        log.parent.mkdir(parents=True, exist_ok=True)
        with log.open("a") as f:
            f.write(lines)
    except OSError as e:
        print(f"mdwatch: cannot write {log}: {e}", file=sys.stderr)


def run_pass(cfg: Config) -> int:
    now = fsutil.now()
    host = str(cfg.get("hostname"))
    _heartbeat(cfg, now)
    try:
        lock_fd = _lock(cfg)
    except _Busy:
        print("another watch is running")
        return 0
    try:
        marker = cfg.home / "hosts" / f".slurm-{host}"
        error = slurm.reachable(cfg)
        if error:
            lease.release(cfg.home, host)
            if not marker.exists():
                fsutil.atomic_write(marker, f"{now} {error}\n")
                warn_once(cfg, f"host {host}: SLURM commands fail ({error}); it does not take the lease until they work")
            _log_slurm_failures(cfg)
            print(f"SLURM unreachable from {host}: {error}")
            return 0
        marker.unlink(missing_ok=True)
        held = lease.acquire(cfg.home, host, now, 3 * int(cfg.get("interval")), float(cfg.get("lease_settle")))
        if held is None:
            current = lease.read_lease(cfg.home)
            print(f"lease held by {current.host if current else 'another host'}")
            return 0
        index = open_index(cfg)
        st = load_state(cfg.home, index, int(cfg.get("keep_hours")))
        emit = Emitter(cfg, Journal(cfg.home, host), held.epoch)
        ctx = Ctx(cfg, st, emit, now, held, holds=attention.held(index, now))
        lost: LeaseLost | None = None
        try:
            _check_hosts(cfg, st, emit, now)
            seen: set[str] = set()
            _handle_queue(ctx, seen)
            _guarded(ctx, "cluster", check_cluster, ctx)
            for jobid, fn in ctx.later:
                _guarded(ctx, jobid, fn)
            _guarded(ctx, "peers", check_peers, ctx)
            _finish_jobs(ctx, _gone_jobs(cfg, st, seen, now), seen)
            _prune(cfg, st, now)
        except LeaseLost as e:
            lost = e
        finally:
            if lost is None:
                try:
                    ctx.check_lease(fresh=True)
                except LeaseLost as e:
                    lost = e
            try:
                emit.flush()
            finally:
                _log_slurm_failures(cfg)
                if lost is None:
                    save_state(cfg.home, st)
        if lost is not None:
            print(f"lease lost to {lost.host}", file=sys.stderr)
        return 0
    finally:
        if lock_fd is not None:
            os.close(lock_fd)

