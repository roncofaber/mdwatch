import functools
import math
import re
import subprocess
import sys
import time
from dataclasses import dataclass

from .config import TERMINAL_EVENTS, Config  # noqa: F401  (re-exported)

RUNNING_STATES = frozenset(
    ["PENDING", "CONFIGURING", "COMPLETING", "RUNNING", "SUSPENDED", "RESIZING", "REQUEUED", "STAGE_OUT", "SIGNALING"]
)
_JOBID = re.compile(r"[0-9]+(_[0-9]+)?")
_IEC = {"": 0, "K": 1, "M": 2, "G": 3, "T": 4, "P": 5, "E": 6}


@dataclass
class QueueRow:
    jobid: str
    state: str
    name: str
    node: str
    elapsed: str
    limit: str
    workdir: str
    reason: str
    submitted: str
    comment: str
    partition: str = ""


@dataclass
class SacctRow:
    jobid: str
    state: str
    name: str
    elapsed: str
    node: str
    exitcode: str
    workdir: str
    stdout: str
    stderr: str
    limit: str
    totalcpu: str
    ncpus: str
    reqmem: str
    comment: str


def to_seconds(s: str) -> int:
    if not s[:1].isdecimal():
        return 0
    d = 0
    if "-" in s:
        head, s = s.split("-", 1)
        d = _num(head)
    parts = [_num(p) for p in s.split(".", 1)[0].split(":")]
    h = m = sec = 0
    if len(parts) == 3:
        h, m, sec = parts
    elif len(parts) == 2:
        m, sec = parts
    elif len(parts) == 1:
        m = parts[0]
    return d * 86400 + h * 3600 + m * 60 + sec


def _num(s: str) -> int:
    return int(s) if s.isdecimal() else 0


def canonical_state(s: str) -> str:
    if s == "COMPLETED":
        return "FINISHED"
    if s.startswith("CANCELLED") or s == "REVOKED":
        return "CANCELLED"
    return s


def is_running_state(s: str) -> bool:
    return s in RUNNING_STATES


def duration_seconds(v: str) -> int | None:
    m = re.fullmatch(r"([0-9]+)([hm]?)", v)
    if not m:
        return None
    return int(m.group(1)) * (60 if m.group(2) == "m" else 3600)


def pend_warn_seconds(v: str, limit: str) -> int | None:
    m = re.fullmatch(r"([0-9]+)%(?::([0-9]+[hm]?))?(?::([0-9]+[hm]?))?", v)
    if not m:
        return duration_seconds(v)
    secs = to_seconds(limit) * int(m.group(1)) // 100
    lo = duration_seconds(m.group(2)) if m.group(2) else None
    hi = duration_seconds(m.group(3)) if m.group(3) else None
    if lo is not None and secs < lo:
        secs = lo
    if hi is not None and secs > hi:
        secs = hi
    return secs


def _cluster_args(cfg: Config) -> list[str]:
    clusters = cfg.get("clusters")
    return ["-M", str(clusters)] if clusters else []


FAILURES: list[tuple[float, str, str]] = []


def _run(argv: list[str], log: bool = True) -> str | None:
    try:
        p = subprocess.run(argv, capture_output=True, text=True, errors="replace", check=False)
    except OSError as e:
        if log:
            FAILURES.append((time.time(), argv[0], str(e)))
        return None
    if p.returncode != 0 and log:
        last = [ln.strip() for ln in p.stderr.splitlines() if ln.strip()][-1:] or [""]
        FAILURES.append((time.time(), argv[0], f"exit {p.returncode}: {last[0]}"))
    return p.stdout if p.returncode == 0 else None


def _lines(out: str | None) -> list[str]:
    return [ln for ln in (out or "").splitlines() if ln]


def reachable(cfg: Config) -> str:
    """Empty when squeue answers, else the error of the failed call."""
    before = len(FAILURES)
    if _run(["squeue", *_cluster_args(cfg), "-h", "-u", str(cfg.get("user")), "-o", "%i"]) is not None:
        return ""
    return FAILURES[-1][2] if len(FAILURES) > before else "squeue failed"


def _squeue(cfg: Config, *args: str) -> list[str]:
    return _lines(_run(["squeue", *_cluster_args(cfg), "-u", str(cfg.get("user")), "-h", *args]))


def squeue_rows(cfg: Config) -> list[QueueRow]:
    rows = []
    for ln in _squeue(cfg, "-o", "%i|%T|%j|%N|%M|%l|%Z|%r|%V|%k|%P"):
        f = ln.split("|", 9)
        f += [""] * (10 - len(f))
        comment, _, partition = f[9].rpartition("|") if "|" in f[9] else (f[9], "", "")
        rows.append(QueueRow(*f[:9], comment, partition))
    return rows


def squeue_dirs(cfg: Config) -> list[tuple[str, str]]:
    out = []
    for ln in _squeue(cfg, "-o", "%i|%Z"):
        jobid, _, workdir = ln.partition("|")
        out.append((jobid, workdir))
    return out


def own_jobs_ahead(cfg: Config, jobid: str) -> list[str]:
    rows = [ln.split("|") + [""] * 4 for ln in _lines(
        _run(["squeue", "-u", str(cfg.get("user")), "-h", "-t", "PD", "-o", "%i|%P|%Q|%r"])
    )]
    me = next((r for r in rows if r[0] == jobid), None)
    if me is None:
        return []
    held = re.compile(r"(Dependency|BeginTime|JobHeld)")
    ahead = [
        r[0] for r in rows
        if r is not me and r[1] == me[1] and _prio(r[2]) > _prio(me[2]) and not held.match(r[3])
    ]
    return ahead[:5]


def _prio(s: str) -> float:
    m = re.match(r"\s*[-+]?(\d+\.?\d*|\.\d+)", s)
    return float(m.group(0)) if m else 0.0


def _iec_bytes(s: str) -> int:
    s = s.strip().removesuffix("B")
    m = re.fullmatch(r"([0-9]+(?:\.[0-9]*)?)([KMGTPE]?)i?", s, re.IGNORECASE)
    if not m:
        return 0
    return math.ceil(float(m.group(1)) * 1024 ** _IEC[m.group(2).upper()])


def sacct_max_rss(cfg: Config, ids: list[str]) -> dict[str, int]:
    if not ids:
        return {}
    out = _run(["sacct", *_cluster_args(cfg), "-n", "--parsable2", "-j", ",".join(ids), "-o", "JobID,MaxRSS"])
    rss: dict[str, int] = {}
    for ln in _lines(out):
        j, _, r = ln.partition("|")
        base = j.split(".", 1)[0]
        rss[base] = max(rss.get(base, 0), _iec_bytes(r))
    return rss


def sacct_finished(cfg: Config, ids: list[str]) -> list[SacctRow]:
    if not ids:
        return []
    out = _run([
        "sacct", *_cluster_args(cfg), "-X", "-n", "--parsable2", "--expand-patterns", "-j", ",".join(ids),
        "-o", "JobID,State,JobName,Elapsed,NodeList,ExitCode,WorkDir,StdOut,StdErr,Timelimit,TotalCPU,AllocCPUS,ReqMem,Comment",
    ])
    rows = []
    for ln in _lines(out):
        f = ln.split("|", 13)
        f += [""] * (14 - len(f))
        if _JOBID.fullmatch(f[0]):
            rows.append(SacctRow(*f))
    return rows


def sacct_recent(cfg: Config, since: str) -> list[tuple[str, str]] | None:
    out = _run([
        "sacct", *_cluster_args(cfg), "-S", since, "-E", "now", "-u", str(cfg.get("user")),
        "-X", "-n", "--parsable2", "-o", "JobID,State",
    ])
    if out is None:
        return None
    rows = []
    for ln in _lines(out):
        j, _, state = ln.partition("|")
        if _JOBID.fullmatch(j):
            rows.append((j, state))
    return rows


def _sacct_first(cfg: Config, jobid: str, fields: str, *extra: str) -> str:
    lines = _lines(_run([
        "sacct", *_cluster_args(cfg), "-X", "-n", "--parsable2", *extra, "-j", jobid, "-o", fields,
    ]))
    return lines[0] if lines else ""


def sacct_state(cfg: Config, jobid: str) -> str:
    words = _sacct_first(cfg, jobid, "State").split()
    return canonical_state(words[0]) if words else ""


def sacct_paths(cfg: Config, jobid: str) -> tuple[str, str, str]:
    f = _sacct_first(cfg, jobid, "WorkDir,StdOut,StdErr", "--expand-patterns").split("|")
    f += [""] * 3
    return f[0], f[1], f[2]


def scontrol_paths(jobid: str) -> tuple[str, str]:
    out = _run(["scontrol", "show", "job", "-o", jobid], log=False) or ""
    paths = {"StdOut": "", "StdErr": ""}
    for tok in out.split():
        k, eq, v = tok.partition("=")
        if eq and k in paths:
            paths[k] = v
    return paths["StdOut"], paths["StdErr"]


@functools.cache
def topology() -> dict[str, tuple[str, str]]:
    """Node to (leaf switch, fabric) from `scontrol show topology`: the level-0 switch listing it and the
    highest-level one; empty without a topology plugin."""
    leaf: dict[str, str] = {}
    top: dict[str, tuple[int, str]] = {}
    for line in _lines(_run(["scontrol", "show", "topology"], log=False)):
        f = dict(kv.split("=", 1) for kv in line.split() if "=" in kv)
        name, nodes = f.get("SwitchName", ""), f.get("Nodes", "")
        if not name or not nodes:
            continue
        level = int(f["Level"]) if f.get("Level", "").isdecimal() else 0
        for n in expand_nodes(nodes) if "[" in nodes else nodes.split(","):
            if level == 0:
                leaf[n] = name
            if n not in top or level > top[n][0]:
                top[n] = (level, name)
    return {n: (leaf.get(n, ""), s) for n, (_, s) in top.items()}


def fabric_of(nodelist: str, partition: str) -> str:
    """The fabric of a job's first node, else its partition."""
    if nodelist and nodelist != "(null)":
        nodes = expand_nodes(nodelist)
        if nodes and nodes[0] in topology():
            return topology()[nodes[0]][1]
    return partition


def leaves_of(nodelist: str) -> set[str]:
    if not nodelist or nodelist == "(null)":
        return set()
    topo = topology()
    return {topo[n][0] for n in expand_nodes(nodelist) if n in topo and topo[n][0]}


@functools.cache
def partition_fabrics(partition: str) -> frozenset[str]:
    """Fabrics of a partition's nodes; empty when unknown."""
    out = _run(["sinfo", "-h", "-p", partition, "-o", "%N"], log=False)
    topo = topology()
    nodes = [n for line in _lines(out) for n in expand_nodes(line.strip())]
    return frozenset(topo[n][1] for n in nodes if n in topo)


def leaf_summary(nodelist: str) -> str:
    """'LEAF:COUNT,...' for a node list, most nodes first; empty without topology."""
    if not nodelist or nodelist == "(null)":
        return ""
    topo, counts = topology(), {}
    for n in expand_nodes(nodelist):
        leaf = topo.get(n, ("", ""))[0]
        if leaf:
            counts[leaf] = counts.get(leaf, 0) + 1
    return ",".join(f"{k}:{v}" for k, v in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])))


def expand_nodes(nodelist: str) -> list[str]:
    return list(_expand(nodelist))


@functools.cache
def _expand(nodelist: str) -> tuple[str, ...]:
    out = _run(["scontrol", "show", "hostnames", nodelist])
    names = out.split("\n") if out and out.strip() else nodelist.split(",")
    return tuple(sorted({n for n in names if n}))


def scancel(cfg: Config, ids: list[str]) -> bool:
    try:
        p = subprocess.run(["scancel", *_cluster_args(cfg), *ids], capture_output=True, text=True,
                           errors="replace", check=False)
    except OSError as e:
        sys.stderr.write(f"mdwatch cancel: scancel failed: {e}\n")
        return False
    if p.returncode != 0 and p.stderr:
        sys.stderr.write(p.stderr if p.stderr.endswith("\n") else p.stderr + "\n")
    return p.returncode == 0
