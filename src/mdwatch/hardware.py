import json
import re
import shlex
import subprocess
import sys

from . import fsutil
from .slurm import _cluster_args, topology

_KV = re.compile(r"(\w+)=(\S*)")
_KEYS = ("partition", "cpus", "sockets", "cores_per_socket", "threads", "mem_gb", "features", "gres")
_DOWN = re.compile(r"DOWN|DRAIN|FAIL|NOT_RESPONDING|MAINT|RESERVED")


def parse_nodes(text: str) -> list[dict]:
    nodes = []
    for line in text.splitlines():
        f = dict(_KV.findall(line))
        if not f.get("NodeName"):
            continue
        try:
            mem = round(int(f.get("RealMemory", "0")) / 1024 / 8) * 8
            cpus = int(f.get("CPUTot", "0"))
        except ValueError:
            continue
        for part in (f.get("Partitions") or "").split(","):
            if part:
                nodes.append({
                    "node": f["NodeName"], "partition": part, "cpus": cpus, "sockets": f.get("Sockets", ""),
                    "cores_per_socket": f.get("CoresPerSocket", ""), "threads": f.get("ThreadsPerCore", ""),
                    "mem_gb": mem, "features": f.get("AvailableFeatures", "(null)"), "gres": f.get("Gres", "(null)"),
                    "state": f.get("State", ""),
                })
    return nodes


def group(nodes: list[dict], models: dict[str, str], topo: dict[str, tuple[str, str]] | None = None) -> list[dict]:
    groups: dict[tuple, dict] = {}
    for n in nodes:
        key = tuple(n[k] for k in _KEYS)
        g = groups.setdefault(key, {**{k: n[k] for k in _KEYS}, "nodes": [], "models": [], "fabrics": [], "leaves": {}})
        g["nodes"].append(n["node"])
        leaf, fabric = (topo or {}).get(n["node"], ("", ""))
        if fabric and fabric not in g["fabrics"]:
            g["fabrics"].append(fabric)
        if leaf:
            g["leaves"][leaf] = g["leaves"].get(leaf, 0) + 1
        m = models.get(n["node"]) or models.get(n["node"].split(".")[0])
        if m and m not in g["models"]:
            g["models"].append(m)
    return sorted(groups.values(), key=lambda g: (g["partition"], -len(g["nodes"])))


def read_models(home) -> dict[str, str]:
    models: dict[str, str] = {}
    for path in sorted((home / "hardware").glob("probe-*.out")):
        node = path.stem.split("-", 1)[1].rsplit("-", 1)[0]
        for line in path.read_text(errors="replace").splitlines():
            key, _, value = line.partition(":")
            if key.strip() == "Model name" and value.strip():
                models[node] = " ".join(value.split())
    return models


def _scontrol_nodes(cfg) -> str | None:
    try:
        p = subprocess.run(["scontrol", *_cluster_args(cfg), "show", "node", "-o"], capture_output=True, text=True,
                           errors="replace", check=False)
    except OSError:
        return None
    return p.stdout if p.returncode == 0 else None


def probe(cfg, groups: list[dict], nodes: list[dict], parts: list[str]) -> int:
    state = {n["node"]: n["state"] for n in nodes}
    out = cfg.home / "hardware"
    out.mkdir(parents=True, exist_ok=True)
    try:
        submit = shlex.split(str(cfg.get("submit_cmd")))
    except ValueError as e:
        sys.stderr.write(f"mdwatch hardware: bad submit_cmd: {e}\n")
        return 2
    failed, k = 0, int(cfg.get("hardware_probe_nodes"))
    for g in groups:
        if g["partition"] not in parts:
            continue
        up = [n for n in g["nodes"] if not _DOWN.search(state.get(n, ""))]
        if not up:
            print(f"{g['partition']}: no node of {g['nodes'][0]}'s group is up; not probed")
            continue
        picks = up if k >= len(up) else [up[round(i * (len(up) - 1) / max(k - 1, 1))] for i in range(k)]
        failed |= _submit(submit, out, g["partition"], picks)
    return failed


def _submit(submit: list[str], out, partition: str, picks: list[str]) -> int:
    failed = 0
    for node in picks:
        argv = [*submit, "-p", partition, "-w", node, "-N", "1", "-n", "1", "-t", "5", "-J", "mdwatch-hw",
                "--comment=mdwatch:off", f"--output={out}/probe-%N-%j.out", "--wrap", "lscpu"]
        try:
            p = subprocess.run(argv, capture_output=True, text=True, errors="replace", check=False)
        except OSError as e:
            sys.stderr.write(f"mdwatch hardware: {node}: {e}\n")
            failed = 1
            continue
        if p.returncode != 0:
            sys.stderr.write(f"mdwatch hardware: {node}: {(p.stderr.strip().splitlines() or ['failed'])[-1]}\n")
            failed = 1
            continue
        print(f"{partition}: probing {node} ({p.stdout.strip()})")
    return failed


def cmd_hardware(cfg, args) -> int:
    argv = list(args.args)
    as_json = "--json" in argv
    argv = [a for a in argv if a != "--json"]
    parts: list[str] = []
    if argv and argv[0] == "--probe":
        parts = argv[1:]
        if not parts:
            sys.stderr.write("usage: mdwatch hardware [--json] | --probe PARTITION...\n")
            return 2
    elif argv:
        sys.stderr.write("usage: mdwatch hardware [--json] | --probe PARTITION...\n")
        return 2
    text = _scontrol_nodes(cfg)
    if text is None:
        sys.stderr.write("mdwatch hardware: scontrol show node failed\n")
        return 1
    nodes = parse_nodes(text)
    topo = topology()
    groups = group(nodes, read_models(cfg.home), topo)
    fsutil.atomic_write(cfg.home / "hardware.json", json.dumps({
        "updated": fsutil.iso(fsutil.now()), "groups": groups,
        "topology": {n: {"leaf": leaf, "fabric": fabric} for n, (leaf, fabric) in sorted(topo.items())}}, indent=1) + "\n")
    if parts:
        return probe(cfg, groups, nodes, parts)
    if as_json:
        print(json.dumps(groups, indent=1))
        return 0
    for g in groups:
        net = f"  {','.join(g['fabrics'])} ({len(g['leaves'])} leaves)" if g["fabrics"] else ""
        print(f"{g['partition']:<14} {len(g['nodes']):>4} nodes  {g['cpus']:>3} cpus "
              f"({g['sockets']}x{g['cores_per_socket']}x{g['threads']})  {g['mem_gb']:>4} GB  "
              f"{g['features']}  {g['gres']}  {'; '.join(g['models']) or 'model unknown (--probe)'}{net}")
    return 0
