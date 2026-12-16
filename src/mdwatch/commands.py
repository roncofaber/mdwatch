import json
import os
import re
import stat
import sys
from urllib.parse import urlsplit

from . import __version__, fsutil, overview, slurm
from .config import SETTINGS
from .index import open_index
from .journal import Journal
from .scheduler import active

_JOBID = re.compile(r"[0-9]+(_[0-9]+)?")


def cmd_cancel(cfg, args) -> int:
    argv = list(args.args)
    ids: list[str] = []
    why = ""
    i = 0
    while i < len(argv):
        if argv[i] == "-m":
            why = argv[i + 1] if i + 1 < len(argv) else ""
            i += 2
        else:
            if not _JOBID.fullmatch(argv[i]):
                sys.stderr.write(f"mdwatch cancel: not a job id: {argv[i]}\n")
                return 2
            ids.append(argv[i])
            i += 1
    if not ids or not why:
        sys.stderr.write("usage: mdwatch cancel JOBID... -m WHY\n")
        return 2
    why = why.replace("\n", " ")
    intent = cfg.home / "intent"
    now = fsutil.now()
    for jid in ids:
        fsutil.atomic_write(intent / jid, f"{now}|{why}\n")
    ok = slurm.scancel(cfg, ids)
    journal = Journal(cfg.home, str(cfg.get("hostname")))
    for jid in ids:
        try:
            journal.append("cancel", {"jobid": jid, "why": why, "ok": ok})
        except OSError as e:
            sys.stderr.write(f"mdwatch cancel: journal write failed for {jid}: {e}\n")
    if ok:
        return 0
    for jid in ids:
        (intent / jid).unlink(missing_ok=True)
    return 1


def _split_json(argv: list[str]) -> tuple[list[str], bool]:
    return [a for a in argv if a != "--json"], "--json" in argv


def cmd_events(cfg, args) -> int:
    rest, as_json = _split_json(list(args.args))
    if len(rest) > 1 or (rest and not rest[0].isdecimal()):
        sys.stderr.write("usage: mdwatch events [N] [--json]\n")
        return 2
    n = int(rest[0]) if rest else 10
    events = open_index(cfg).last_events(n)
    if as_json:
        print(json.dumps(events))
        return 0
    for e in events:
        extra = str(e.get("elapsed", ""))
        if e.get("exitcode") not in (None, "", "0:0"):
            extra += f" exit {e['exitcode']}"
        print(f"{e.get('timestamp', '')}  {e.get('state', '')!s:<13} job {e.get('jobid', '')!s:<12} "
              f"{e.get('name', '')!s:<24} {extra}")
    return 0


BLOCK = 64 * 1024


def _tail(path: str, lines: int) -> str | None:
    if not path:
        return None
    try:
        st = os.stat(path)
        if not stat.S_ISREG(st.st_mode) or lines <= 0:
            return ""
        with open(path, "rb") as f:
            pos, data = st.st_size, b""
            while pos > 0 and data.count(b"\n") <= lines:
                step = min(BLOCK, pos)
                pos -= step
                f.seek(pos)
                data = f.read(step) + data
                if pos > 0 and b"\n" not in data:
                    break
    except OSError:
        return None
    *whole, rest = data.split(b"\n")
    kept = [line + b"\n" for line in whole] + ([rest] if rest else [])
    return b"".join(kept[-lines:]).decode(errors="replace")


def cmd_show(cfg, args) -> int:
    rest, as_json = _split_json(list(args.args))
    if not rest or len(rest) > 2 or (len(rest) == 2 and not rest[1].isdecimal()):
        sys.stderr.write("usage: mdwatch show JOBID [LINES] [--json]\n")
        return 2
    jobid, lines = rest[0], int(rest[1]) if len(rest) == 2 else 40
    event = open_index(cfg).latest_event(jobid)
    workdir, stdout, stderr = slurm.sacct_paths(cfg, jobid)
    tails = [(p, _tail(p, lines)) for p in (stdout, stderr)]
    if as_json:
        print(json.dumps({
            "event": event, "workdir": workdir,
            "stdout": {"path": stdout, "tail": tails[0][1]},
            "stderr": {"path": stderr, "tail": tails[1][1]},
        }))
        return 0
    print(json.dumps(event, indent=2) if event else f"no mdwatch event for job {jobid}")
    print(f"workdir: {workdir or '?'}")
    for path, text in tails:
        if text is None:
            continue
        print(f"--- tail -n {lines} {path}")
        sys.stdout.write(text)
    return 0


def _known_jobs(cfg) -> int:
    try:
        return len(json.loads((cfg.home / "collector" / "state.json").read_text())["jobs"])
    except (OSError, ValueError, KeyError, TypeError):
        return 0


def _warnings(cfg) -> list[str]:
    try:
        return (cfg.home / "logs" / "warnings.log").read_text(errors="replace").splitlines()[-5:]
    except OSError:
        return []


def _hooks_active(cfg) -> int:
    try:
        return sum(1 for p in cfg.hooks_dir.iterdir() if p.is_file() and os.access(p, os.X_OK))
    except OSError:
        return 0


def _index_where(cfg) -> str:
    db = open_index(cfg).db
    file = db.execute("pragma database_list").fetchone()[2]
    return file or "in memory"


def _mask_url(url: str) -> str:
    try:
        parts = urlsplit(url)
    except ValueError:
        return url
    body = parts.netloc + parts.path
    if "@" not in body:
        return url
    host, slash, path = body.rpartition("@")[2].partition("/")
    return parts._replace(netloc=f"***@{host}", path=slash + path).geturl()


def _shown(key: str, value):
    return _mask_url(value) if key == "ntfy_url" and isinstance(value, str) else value


def cmd_status(cfg, args) -> int:
    now = fsutil.now()
    beat = overview.health(cfg, now)
    held, hosts, warnings = beat["lease"], beat["hosts"], _warnings(cfg)
    index, scheduler, hooks = _index_where(cfg), active(), _hooks_active(cfg)
    clusters = str(cfg.get("clusters")) or "local"
    if "--json" in args.args:
        print(json.dumps({
            "version": __version__, "user": cfg.get("user"), "clusters": clusters, "home": str(cfg.home),
            "hooks_active": hooks, "scheduler": scheduler, "hosts": hosts, "warnings": warnings,
            "known_jobs": _known_jobs(cfg), "lease": held, "index": index,
            "settings": {k: {"value": _shown(k, cfg.values[k]), "source": cfg.sources[k]} for k in SETTINGS},
        }))
        return 0
    print(f"mdwatch {__version__}")
    print(f"  user:        {cfg.get('user')}")
    print(f"  clusters:    {clusters}")
    print(f"  ntfy topic:  {cfg.get('ntfy_topic') or 'disabled'}")
    print(f"  state dir:   {cfg.home}")
    print(f"  hooks dir:   {cfg.hooks_dir} ({hooks} active)")
    print(f"  scheduler:   {scheduler if scheduler != 'none' else 'none (run: mdwatch install)'}")
    if (cfg.home / "hosts").is_dir():
        print("  hosts:       " + "".join(f"{h['host']} ({h['age_min']} min ago) " for h in hosts))
    if held is None:
        print("  lease:       none")
    else:
        print(f"  lease:       {held['host']} (epoch {held['epoch']}, expires in {held['expires_in']} s)")
    print(f"  index:       {index}")
    changed = [k for k in SETTINGS if cfg.sources[k] != "default"]
    if changed:
        print("  settings:    " + ", ".join(f"{k}={_shown(k, cfg.values[k])} ({cfg.sources[k]})" for k in changed))
    if warnings:
        print(f"  warnings (last 5 of {cfg.home / 'logs' / 'warnings.log'}):")
        for w in warnings:
            print(f"    {w}")
    return 0


def cmd_campaign(cfg, args) -> int:
    from . import campaigns, jobs

    usage = ("usage: mdwatch campaign add NAME DIR... [-m DESCRIPTION] | list [--json] "
             "| show NAME [--json] | remove NAME\n")
    argv, as_json = _split_json(list(args.args))
    if not argv:
        sys.stderr.write(usage)
        return 2
    sub, rest = argv[0], argv[1:]
    if sub == "add":
        description = ""
        if "-m" in rest:
            i = rest.index("-m")
            if i + 1 >= len(rest):
                sys.stderr.write(usage)
                return 2
            description = rest[i + 1]
            del rest[i:i + 2]
        if len(rest) < 2 or as_json:
            sys.stderr.write(usage)
            return 2
        if not campaigns.NAME.fullmatch(rest[0]):
            sys.stderr.write(f"mdwatch campaign: bad name: {rest[0]}\n")
            return 2
        campaigns.add(cfg.home, rest[0], rest[1:], description)
        return 0
    if sub == "remove" and len(rest) == 1 and not as_json:
        if not campaigns.NAME.fullmatch(rest[0]):
            sys.stderr.write(f"mdwatch campaign: bad name: {rest[0]}\n")
            return 2
        if campaigns.remove(cfg.home, rest[0]):
            return 0
        sys.stderr.write(f"mdwatch campaign: no such campaign: {rest[0]}\n")
        return 2
    if sub == "list" and not rest:
        chosen = campaigns.load_all(cfg.home)
    elif sub == "show" and len(rest) == 1:
        chosen = [c for c in campaigns.load_all(cfg.home) if c.name == rest[0]]
        if not chosen:
            sys.stderr.write(f"mdwatch campaign: no such campaign: {rest[0]}\n")
            return 2
    else:
        sys.stderr.write(usage)
        return 2
    all_jobs = jobs.summarize(open_index(cfg).records("job_event"))
    out = [campaigns.summary(c, all_jobs) for c in chosen]
    if sub == "show":
        out = out[0]
    if as_json:
        print(json.dumps(out))
        return 0
    for s in [out] if sub == "show" else out:
        counts = " ".join(f"{k}={v}" for k, v in sorted(s["counts"].items())) or "no jobs"
        print(f"{s['name']}  {counts}  {' '.join(s['dirs'])}"
              + (f"  # {s['description']}" if s["description"] else ""))
        if sub == "show":
            for j in s["jobs"]:
                print(f"  {j['jobid']:<10} {j['phase']:<10} {j['last_state']:<18} {j['name']}")
    return 0


def cmd_attention(cfg, args) -> int:
    from . import attention

    usage = "usage: mdwatch attention [--all] [--json] | ack ID... -m WHY [--by NAME] [--until resolved|DUR]\n"
    argv = list(args.args)
    if argv and argv[0] == "ack":
        rest = argv[1:]
        opts = {}
        for flag in ("-m", "--by", "--until"):
            if flag in rest:
                i = rest.index(flag)
                if i + 1 >= len(rest):
                    sys.stderr.write(usage)
                    return 2
                opts[flag] = rest[i + 1]
                del rest[i:i + 2]
        if not rest or not opts.get("-m"):
            sys.stderr.write(usage)
            return 2
        until: str | int | None = opts.get("--until")
        if until is not None and until != "resolved":
            secs = slurm.duration_seconds(until)
            if not secs:
                sys.stderr.write(usage)
                return 2
            until = fsutil.now() + secs
        return attention.ack(cfg, rest, opts.get("--by") or str(cfg.get("user")), opts["-m"], until)
    rest, as_json = _split_json(argv)
    show_all = "--all" in rest
    if [a for a in rest if a != "--all"]:
        sys.stderr.write(usage)
        return 2
    from . import overview

    found = attention.load_with_health(
        cfg, overview.health(cfg, fsutil.now()), include_closed=show_all)
    if as_json:
        print(json.dumps(found))
        return 0
    for i in found:
        flag = "  ESCALATED" if i["escalated"] else ""
        closed = ""
        if not i["open"]:
            c = i["closed_by"]
            closed = f"  closed by {c['by']}: {c['why']}" if "by" in c else f"  closed by {c['event']}"
        print(f"{i['id']}  {i['state']}  {i['name']}  since {i['first_ts']}  x{i['count']}{flag}{closed}")
    return 0


def _table(rows: list[list[str]]) -> None:
    widths = [max(len(r[i]) for r in rows) for i in range(len(rows[0]))]
    for r in rows:
        print("  ".join(c.ljust(w) for c, w in zip(r, widths, strict=True)).rstrip())


def cmd_nodes(cfg, args) -> int:
    from . import nodes

    usage = "usage: mdwatch nodes [--json|--markdown] | clear NODE... -m WHY [--by NAME]\n"
    argv = list(args.args)
    if argv and argv[0] == "clear":
        rest = argv[1:]
        opts = {}
        for flag in ("-m", "--by"):
            if flag in rest:
                i = rest.index(flag)
                if i + 1 >= len(rest):
                    sys.stderr.write(usage)
                    return 2
                opts[flag] = rest[i + 1]
                del rest[i:i + 2]
        if not rest or not opts.get("-m"):
            sys.stderr.write(usage)
            return 2
        return nodes.clear(cfg, rest, opts.get("--by") or str(cfg.get("user")), opts["-m"])
    rest, as_json = _split_json(argv)
    markdown = "--markdown" in rest
    rest = [a for a in rest if a != "--markdown"]
    if rest or (markdown and as_json):
        sys.stderr.write(usage)
        return 2
    rep = nodes.report(cfg, open_index(cfg))
    if as_json:
        print(json.dumps(rep))
        return 0
    sections = [
        ("excluded", ["NODE", "LEAF", "LAYER", "PARTITION", "RECHECK", "STATUS", "REASON"],
         [[e["node"], e["leaf"], e["layer"], e["partition"], e["recheck"], e["status"], e["reason"]]
          for e in rep["excluded"]]),
        (f"suspects (SLOW or NODE_FAIL in the last {rep['suspect_days']} days)", ["NODE", "LEAF", "JOBS", "EVENTS", "LAST"],
         [[s["node"], s["leaf"], ",".join(s["jobs"]), ",".join(s["states"]), s["last_ts"]] for s in rep["suspects"]]),
        ("leaves with more than one excluded or suspect node", ["LEAF", "NODES", "EXCLUDED", "SUSPECTS", "LIST"],
         [[g["leaf"], str(g["size"]), str(g["excluded"]), str(g["suspects"]), ",".join(g["nodes"])] for g in rep["leaves"]]),
        ("cleared", ["NODE", "LEAF", "BY", "WHY", "WHEN"],
         [[c["node"], c["leaf"], c["by"], c["why"], c["ts"]] for c in rep["cleared"]]),
    ]
    if markdown:
        print(f"# Node report ({fsutil.iso(fsutil.now())})")
        if rep["excluded_error"]:
            print(f"\nWarning: {rep['excluded_error']}")
        for title, head, rows in sections:
            print(f"\n## {title[0].upper()}{title[1:]}\n")
            if not rows:
                print("None.")
                continue
            print("| " + " | ".join(head) + " |")
            print("|" + "---|" * len(head))
            for r in rows:
                print("| " + " | ".join((c or "-").replace("|", "\\|") for c in r) + " |")
        return 0
    if rep["excluded_error"]:
        print(f"warning: {rep['excluded_error']}")
    for title, head, rows in sections:
        if not rows and title.startswith(("leaves", "cleared")):
            continue
        print(title)
        if rows:
            _table([head, *[[c or "-" for c in r] for r in rows]])
        else:
            print("  none")
    return 0
