from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

from .config import Config
from .emit import Emitter
from .slurm import QueueRow, own_jobs_ahead, pend_warn_seconds
from .tags import tag_value, tags_str
from .warnlog import warn_once

if TYPE_CHECKING:
    from .collector import CollectorState, JobState


@dataclass
class Ctx:
    cfg: Config
    st: "CollectorState"
    emit: Emitter
    now: int


def _announce(ctx: Ctx, jobid: str, js: "JobState", name: str, state: str, fields: dict[str, str]) -> None:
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


def check_pending(ctx: Ctx, row: QueueRow, js: "JobState", prev: str | None) -> None:
    jobid, reason, tags = row.jobid, row.reason, js.tags
    if reason.startswith("DependencyNeverSatisfied") and "depnever" not in js.flags:
        _announce(ctx, jobid, js, row.name, "DEPENDENCY_NEVER_SATISFIED", {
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
        return
    if js.pend_since is None:
        js.pend_since = ctx.now
        if prev is None:
            js.pend_since = _submit_epoch(row.submitted) or ctx.now
    if ctx.now - js.pend_since < secs or "pend" in js.flags:
        return
    waited = (ctx.now - js.pend_since) // 60
    ahead = own_jobs_ahead(ctx.cfg, jobid) if reason == "Priority" else []
    note = f"; behind your own {','.join(ahead)} (lower them: scontrol update JobId={ahead[0]} Nice=100)" if ahead else ""
    _announce(ctx, jobid, js, row.name, "PENDING_TOO_LONG", {
        "reason": reason, "pending_hours": str(waited // 60), "pending_minutes": str(waited),
        "submitted": row.submitted, "timelimit": row.limit, "workdir": row.workdir,
        "ahead_own": ",".join(ahead), "tags": tags_str(tags)})
    ctx.emit.notify(jobid, row.name, "PENDING_TOO_LONG",
                    f"pending {waited // 60}h{waited % 60}m: {reason.split(',')[0]}{note}", tags)
    js.flags.add("pend")


def check_running(ctx: Ctx, row: QueueRow, js: "JobState") -> None:
    """Filled in by the running-job task."""
