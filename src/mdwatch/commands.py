import re
import sys

from . import fsutil, slurm
from .journal import Journal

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
        journal.append("cancel", {"jobid": jid, "why": why, "ok": ok})
    if ok:
        return 0
    for jid in ids:
        (intent / jid).unlink(missing_ok=True)
    return 1
