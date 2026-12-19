import os
import re
import shlex
import subprocess
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING

from . import fsutil, lease
from .config import Config
from .emit import Emitter
from .slurm import (
    QueueRow,
    own_jobs_ahead,
    pend_warn_seconds,
    scontrol_paths,
    to_seconds,
)
from .tags import tag_value, tags_str
from .warnlog import warn_once

if TYPE_CHECKING:
    from .collector import CollectorState, JobState


class LeaseLost(Exception):
    def __init__(self, host: str):
        super().__init__(host)
        self.host = host


@dataclass
class Ctx:
    cfg: Config
    st: "CollectorState"
    emit: Emitter
    now: int
    held: lease.Lease | None = None
    checked: bool = False
    holds: dict[str, dict] = field(default_factory=dict)
    queue: list[QueueRow] = field(default_factory=list)
    later: list = field(default_factory=list)

    def new_job(self) -> None:
        self.checked = False

    def check_lease(self, fresh: bool = False) -> None:
        if self.held is None or (self.checked and not fresh):
            return
        current = lease.read_lease(self.cfg.home)
        self.checked = True
        if current is not None and (current.host, current.epoch) != (self.held.host, self.held.epoch):
            raise LeaseLost(current.host)


def announce(ctx: Ctx, jobid: str, js: "JobState", name: str, state: str, fields: dict[str, str]) -> None:
    ctx.check_lease()
    n = js.counts.get(state, 0) + 1
    ctx.emit.emit(jobid, name, state, n, fields)
    js.counts[state] = n
    js.state = {"SUBMITTED": "PENDING", "REQUEUED": "PENDING", "STARTED": "RUNNING"}.get(state, state)
    js.time = ctx.now


def _submit_epoch(submitted: str) -> int | None:
    try:
        return int(datetime.strptime(submitted, "%Y-%m-%dT%H:%M:%S").timestamp())
    except ValueError:
        return None


def run_check(setting: str, jobid: str, timeout: int) -> str | None:
    return check_output(setting, jobid, timeout)[0]


def check_output(setting: str, jobid: str, timeout: int) -> tuple[str | None, str]:
    """(output lines joined, "") or (None, why it failed; empty when no command is set)."""
    try:
        cmd = shlex.split(setting)
    except ValueError as e:
        return None, f"cannot parse the command: {e}"
    if not cmd:
        return None, ""
    try:
        code, stdout, stderr = fsutil.run_bounded([*cmd, jobid], timeout)
    except (OSError, subprocess.SubprocessError) as e:
        return None, str(e)
    if code is None:
        return None, f"timed out after {timeout}s"
    if code != 0:
        last = [ln for ln in stderr.splitlines() if ln.strip()][-1:] or [""]
        return None, f"exit {code}{': ' + last[0].strip() if last[0] else ''}"
    return "; ".join([ln for ln in stdout.splitlines() if ln][:20]), ""


def check_pending(ctx: Ctx, row: QueueRow, js: "JobState", prev: str | None) -> None:
    jobid, reason, tags = row.jobid, row.reason, js.tags
    if reason.startswith("DependencyNeverSatisfied") and "depnever" not in js.flags:
        announce(ctx, jobid, js, row.name, "DEPENDENCY_NEVER_SATISFIED", {
            "reason": reason, "submitted": row.submitted, "timelimit": row.limit,
            "workdir": row.workdir, "tags": tags_str(tags)})
        ctx.emit.notify(jobid, row.name, "DEPENDENCY_NEVER_SATISFIED", "its dependency can never be met", tags)
        js.flags.add("depnever")
    warn = tag_value(tags, "pend_warn") or str(ctx.cfg.get("pend_warn"))
    if not warn or warn == "off":
        return
    secs = pend_warn_seconds(warn, row.limit)
    if secs is None:
        if "badpend" not in js.flags:
            warn_once(ctx.cfg, f"job {jobid}: invalid pend_warn={warn} (use N, Nh, Nm or PCT%[:MIN[:MAX]])")
        js.flags.add("badpend")
        return
    if secs <= 0:
        return
    if reason in ("Dependency", "BeginTime"):
        js.pend_since = None
        js.pend_at = None
        return
    if js.pend_since is None:
        js.pend_since = ctx.now
        if not prev:
            js.pend_since = _submit_epoch(row.submitted) or ctx.now
    if ctx.now - js.pend_since < secs:
        return
    repeat = js.pend_at is not None
    if repeat:
        every = float(ctx.cfg.get("pend_repeat"))
        if every <= 0 or ctx.now - js.pend_at < every * 3600:
            return
    waited = (ctx.now - js.pend_since) // 60
    ahead = own_jobs_ahead(ctx.cfg, jobid) if reason == "Priority" else []
    note = f"; behind your own {','.join(ahead)} (lower them: scontrol update JobId={ahead[0]} Nice=100)" if ahead else ""
    where = run_check(str(ctx.cfg.get("pend_check")), jobid, int(ctx.cfg.get("check_timeout"))) or ""
    last = ctx.holds.get(f"{jobid}:PENDING_TOO_LONG")
    if repeat and last is not None and tuple(last.get(k, "") for k in ("reason", "ahead_own", "pend_check")) \
            == (reason, ",".join(ahead), where):
        js.pend_at = ctx.now
        return
    announce(ctx, jobid, js, row.name, "PENDING_TOO_LONG", {
        "reason": reason, "pending_hours": str(waited // 60), "pending_minutes": str(waited),
        "submitted": row.submitted, "timelimit": row.limit, "workdir": row.workdir,
        "ahead_own": ",".join(ahead), "pend_check": where, "repeat": str(int(repeat)),
        "tags": tags_str(tags)})
    ctx.emit.notify(jobid, row.name, "PENDING_TOO_LONG",
                    f"pending {waited // 60}h{waited % 60}m: {reason.split(',')[0]}{note}"
                    f"{' | ' + where if where else ''}", tags)
    js.pend_at = ctx.now


_MOVE = re.compile(r"(moved|would move) \S+ from (\S+) to (\S+) \(idle=(\d+)\)")


def check_move(ctx: Ctx, row: QueueRow, js: "JobState") -> None:
    cfg, now, jobid, tags = ctx.cfg, ctx.now, row.jobid, js.tags
    setting, allowed = str(cfg.get("pend_move")), tag_value(tags, "move")
    if not setting or not allowed or allowed == "off" or row.reason not in ("Resources", "Priority"):
        js.move_since = None
        return
    if js.move_since is None:
        js.move_since = now
    every = int(cfg.get("pend_move_every")) * 60
    if now - js.move_since < int(cfg.get("pend_move_after")) * 60 or (js.move_at is not None and now - js.move_at < every):
        return
    js.move_at = now
    if ctx.st.cluster_slow:
        from .slurm import partition_fabrics

        slow = set(ctx.st.cluster_slow)
        keep = [p for p in allowed.split(":") if not (partition_fabrics(p) and partition_fabrics(p) <= slow)]
        if not keep:
            return
        allowed = ":".join(keep)
    if js.moved is not None and "movefail" not in js.flags:
        src, dst, at = js.moved
        announce(ctx, jobid, js, row.name, "MOVE_DID_NOT_START", {
            "from": src, "to": dst, "moved_minutes": str((now - at) // 60), "reason": row.reason,
            "workdir": row.workdir, "tags": tags_str(tags)})
        ctx.emit.notify(jobid, row.name, "MOVE_DID_NOT_START", f"on {dst} {(now - at) // 60} min after the move: "
                        f"{row.reason}", tags)
        js.flags.add("movefail")
    try:
        cmd = shlex.split(setting)
        code, stdout, _ = fsutil.run_bounded([*cmd, jobid, allowed], int(cfg.get("check_timeout")))
    except (ValueError, OSError, subprocess.SubprocessError) as e:
        warn_once(cfg, f"pend_move failed: {e}")
        return
    found = [m for m in map(_MOVE.match, stdout.splitlines()) if m]
    if code != 0 or not found:
        return
    m = found[-1]
    fields = {"from": m[2], "to": m[3], "idle": m[4], "workdir": row.workdir, "tags": tags_str(tags)}
    if m[1] == "moved":
        announce(ctx, jobid, js, row.name, "JOB_MOVED", fields)
        ctx.emit.notify(jobid, row.name, "JOB_MOVED", f"from {m[2]} to {m[3]} ({m[4]} idle nodes there)", tags)
        js.moved = (m[2], m[3], now)
        js.flags.discard("movefail")
    elif f"plan:{m[3]}" not in js.flags:
        announce(ctx, jobid, js, row.name, "MOVE_PLANNED", fields)
        js.flags.add(f"plan:{m[3]}")


def _recent_file(path: str, depth: int, cutoff: float) -> bool:
    def walk(top: str) -> bool:
        stack = [(top, 1)]
        while stack:
            d, level = stack.pop()
            try:
                with os.scandir(d) as it:
                    for e in it:
                        try:
                            if e.is_file(follow_symlinks=False):
                                if e.stat(follow_symlinks=False).st_mtime > cutoff:
                                    return True
                            elif level < depth and e.is_dir(follow_symlinks=False):
                                stack.append((e.path, level + 1))
                        except OSError:
                            continue
            except OSError:
                pass
        return False

    if os.path.isdir(path) and not os.path.islink(path):
        return depth >= 1 and walk(path)
    try:
        return os.path.isfile(path) and not os.path.islink(path) and os.stat(path).st_mtime > cutoff
    except OSError:
        return False


def _job_active(ctx: Ctx, jobid: str, js: "JobState", workdir: str, minutes: int) -> bool:
    if js.paths is None:
        js.paths = scontrol_paths(jobid)
    depth = int(ctx.cfg.get("stall_depth"))
    cutoff = fsutil.now() - minutes * 60
    for p in (*js.paths, tag_value(js.tags, "watch")):
        if p and os.path.exists(p) and _recent_file(p, depth, cutoff):
            return True
    if not os.path.isdir(workdir):
        return True
    return _recent_file(workdir, depth, cutoff)


def check_running(ctx: Ctx, row: QueueRow, js: "JobState") -> None:
    from .rate import check_rate

    jobid, tags, flags = row.jobid, js.tags, js.flags
    e, limit = to_seconds(row.elapsed), to_seconds(row.limit)
    warn = tag_value(tags, "walltime_warn")
    if warn != "off" and not warn.isdecimal():
        warn = str(ctx.cfg.get("walltime_warn"))
    if warn != "off" and limit > 0 and "near" not in flags and e * 100 // limit >= int(warn):
        announce(ctx, jobid, js, row.name, "NEAR_TIMEOUT", {
            "node": row.node, "elapsed": row.elapsed, "timelimit": row.limit,
            "workdir": row.workdir, "tags": tags_str(tags)})
        ctx.emit.notify(jobid, row.name, "NEAR_TIMEOUT", f"at {row.elapsed} of {row.limit}", tags)
        flags.add("near")
    stall_s = tag_value(tags, "stall") or str(ctx.cfg.get("stall_minutes"))
    if stall_s.isdecimal() and int(stall_s) > 0 and e > int(stall_s) * 60:
        stall = int(stall_s)
        if _job_active(ctx, jobid, js, row.workdir, stall):
            flags.discard("stall")
        elif "stall" not in flags:
            announce(ctx, jobid, js, row.name, "STALLED", {
                "node": row.node, "elapsed": row.elapsed, "timelimit": row.limit,
                "workdir": row.workdir, "idle_minutes": str(stall), "tags": tags_str(tags)})
            ctx.emit.notify(jobid, row.name, "STALLED", f"on {row.node}: no output for {stall} min", tags)
            flags.add("stall")
    check_rate(ctx, row, js)
