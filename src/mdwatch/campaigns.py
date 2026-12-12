import json
import os
import re
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path

from . import fsutil
from .jobs import Job

NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


@dataclass
class Campaign:
    name: str
    dirs: list[str]
    description: str = ""


def _root(home: Path) -> Path:
    return home / "campaigns"


def load_all(home: Path) -> list[Campaign]:
    out = []
    for path in sorted(_root(home).glob("*/campaign.toml")):
        try:
            with open(path, "rb") as f:
                data = tomllib.load(f)
        except (OSError, tomllib.TOMLDecodeError) as e:
            sys.stderr.write(f"mdwatch: skipping unreadable campaign file {path}: {e}\n")
            continue
        dirs = data.get("dirs", [])
        out.append(Campaign(path.parent.name, [str(d) for d in dirs] if isinstance(dirs, list) else [],
                            str(data.get("description", ""))))
    return out


def _quote(v: str) -> str:
    return json.dumps(v, ensure_ascii=False).replace("\x7f", "\\u007f")


def add(home: Path, name: str, dirs: list[str], description: str) -> Campaign:
    resolved = list(dict.fromkeys(str(Path(d).resolve()) for d in dirs))
    c = Campaign(name, resolved, description)
    body = (f"description = {_quote(description)}\n"
            f"dirs = [{', '.join(_quote(d) for d in resolved)}]\n")
    fsutil.atomic_write(_root(home) / name / "campaign.toml", body)
    return c


def remove(home: Path, name: str) -> bool:
    if not NAME.fullmatch(name):
        return False
    folder = _root(home) / name
    if not (folder / "campaign.toml").exists():
        return False
    (folder / "campaign.toml").unlink()
    for extra in folder.glob(".campaign.toml.*.tmp"):
        extra.unlink(missing_ok=True)
    try:
        folder.rmdir()
    except OSError:
        pass
    return True


def _under(path: str, root: str) -> bool:
    return path == root or path.startswith(root.rstrip("/") + "/")


def member(c: Campaign, job: Job) -> bool:
    if job.tags.get("campaign") == c.name:
        return True
    if not job.workdir:
        return False
    plain = os.path.normpath(job.workdir)
    if any(_under(plain, d) for d in c.dirs):
        return True
    real = os.path.realpath(job.workdir)
    return real != plain and any(_under(real, d) for d in c.dirs)


def _float(v: object) -> float | None:
    try:
        return float(v)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def summary(c: Campaign, jobs: dict[str, Job]) -> dict:
    members = [j for j in jobs.values() if member(c, j)]
    counts: dict[str, int] = {}
    rows = []
    for j in members:
        counts[j.phase] = counts.get(j.phase, 0) + 1
        rate = next((_float(e.get("rate")) for e in reversed(j.events)
                     if e.get("state") == "SLOW" and _float(e.get("rate")) is not None), None)
        rows.append({
            "jobid": j.jobid, "name": j.name, "phase": j.phase, "last_state": j.last_state,
            "last_ts": j.last_ts, "workdir": j.workdir, "rate": rate,
            "expected_rate": _float(j.tags.get("rate")),
        })
    return {"name": c.name, "dirs": c.dirs, "description": c.description, "counts": counts, "jobs": rows}
