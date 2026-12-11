import os
import re
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING

from .config import Config
from .slurm import expand_nodes
from .tags import tag_set, tag_value
from .warnlog import warn_once

if TYPE_CHECKING:
    from .collector import CollectorState

_NAME = re.compile(r"[A-Za-z0-9_-]+")
_KV = re.compile(r"[a-z][a-z0-9_]*=")


def job_probe(tags: list[str]) -> str:
    p = tag_value(tags, "probe")
    if not p and (tag_set(tags, "lammps") or tag_set(tags, "target") or tag_value(tags, "rate")
                  or tag_value(tags, "target")):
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
        p = subprocess.run(
            ["timeout", str(cfg.get("probe_timeout")), str(path), mode, *dirs],
            capture_output=True, text=True, errors="replace", env=full, check=False,
        )
    except OSError:
        return []
    pairs = [tuple(ln.split("=", 1)) for ln in p.stdout.splitlines() if _KV.match(ln)]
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
