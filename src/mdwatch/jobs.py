from dataclasses import dataclass, field

from .config import TERMINAL_EVENTS

TERMINAL = frozenset(TERMINAL_EVENTS.split())
_PENDING = frozenset({"SUBMITTED", "REQUEUED"})


@dataclass
class Job:
    jobid: str
    name: str = ""
    workdir: str = ""
    phase: str = "PENDING"
    last_state: str = ""
    last_ts: str = ""
    tags: dict[str, str] = field(default_factory=dict)
    events: list[dict] = field(default_factory=list)


def parse_tags(tags: object) -> dict[str, str]:
    out: dict[str, str] = {}
    items = tags.split() if isinstance(tags, str) else tags if isinstance(tags, list) else []
    for t in items:
        key, _, value = str(t).partition("=")
        out[key] = value
    return out


def summarize(events: list[dict]) -> dict[str, Job]:
    jobs: dict[str, Job] = {}
    for e in events:
        jobid = e.get("jobid")
        if jobid is None:
            continue
        job = jobs.setdefault(str(jobid), Job(str(jobid)))
        job.events.append(e)
        state = str(e.get("state", ""))
        job.last_state = state
        job.last_ts = str(e.get("ts", ""))
        if state in TERMINAL:
            job.phase = state
        elif state in _PENDING:
            job.phase = "PENDING"
        elif state == "STARTED":
            job.phase = "RUNNING"
        if e.get("name"):
            job.name = str(e["name"])
        if e.get("workdir"):
            job.workdir = str(e["workdir"])
        if e.get("tags"):
            job.tags = parse_tags(e["tags"])
    return jobs
