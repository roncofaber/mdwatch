import fcntl
import json
import os
import re
import shutil
import sys
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

from . import fsutil, scheduler
from .collector import TERMINAL, CollectorState, JobState, save_state
from .config import SETTINGS, Config, _unquote
from .index import open_index
from .journal import RESERVED, Journal
from .slurm import canonical_state

LOCK_WAIT = 120
_EVENT_NAME = re.compile(r"^\d{4}-\d\d-\d\dT\d{6}Z_(\d+(?:_\d+)?)_([A-Z_]+)$")


class MigrateError(Exception):
    pass


@contextmanager
def _legacy_lock(legacy_state: Path):
    try:
        fd = os.open(legacy_state / "watch.lock", os.O_RDWR | os.O_CREAT, 0o644)
    except OSError as e:
        raise MigrateError(f"cannot open {legacy_state / 'watch.lock'}: {e.strerror}") from None
    deadline = time.monotonic() + LOCK_WAIT
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise MigrateError(f"a bash-collector watch pass held {legacy_state / 'watch.lock'} for {LOCK_WAIT} s; "
                                       "try again") from None
                time.sleep(0.2)
        yield
    finally:
        os.close(fd)


def _settle(seconds: int) -> None:
    time.sleep(seconds)


def _read(path: Path) -> str:
    try:
        return path.read_text(errors="replace")
    except OSError:
        return ""


def _copy_new(src: Path, dst: Path) -> int:
    n = 0
    if not src.is_dir():
        return 0
    for path in sorted(src.rglob("*")):
        target = dst / path.relative_to(src)
        if path.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        elif path.is_file() and not target.exists():
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, target)
            n += 1
    return n


def _event_ts(body: dict, src: Path) -> str:
    ts = str(body.get("timestamp", ""))
    try:
        datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ")
        return ts
    except ValueError:
        return fsutil.iso(int(src.stat().st_mtime))


def _rank(state: str) -> int:
    if state in TERMINAL:
        return 4
    return {"SUBMITTED": 0, "REQUEUED": 1, "STARTED": 2}.get(state, 3)


def _copy_events(cfg: Config, legacy_state: Path, report: list[str]) -> dict[str, dict[str, int]]:
    counts: dict[str, dict[str, int]] = {}
    journal = Journal(cfg.home, str(cfg.get("hostname")))
    (cfg.home / "events").mkdir(parents=True, exist_ok=True)
    n = 0
    entries: list[tuple[tuple[str, str, int], Path, dict, str]] = []
    for src in sorted((legacy_state / "events").glob("*.json")):
        shutil.copy2(src, cfg.home / "events" / src.name)
        n += 1
        try:
            body = json.loads(src.read_text())
            if not isinstance(body, dict):
                raise TypeError("not an object")
        except (OSError, ValueError, TypeError):
            report.append(f"event {src.name} is not valid JSON; copied, not journaled")
            continue
        jobid, state = str(body.get("jobid", "")), str(body.get("state", ""))
        m = _EVENT_NAME.match(src.stem)
        if m and not (jobid and state):
            jobid, state = m.groups()
        if jobid and state:
            by_state = counts.setdefault(jobid, {})
            by_state[state] = by_state.get(state, 0) + 1
        ts = _event_ts(body, src)
        entries.append(((ts, jobid, _rank(state)), src, body, ts))
    for _, src, body, ts in sorted(entries, key=lambda e: e[0]):
        journal.append("job_event", {k: v for k, v in body.items() if k not in RESERVED},
                       id=f"legacy:{src.stem}", ts=ts)
    report.append(f"events: {n} copied with their times and journaled")
    return counts


def _known_jobs(legacy_state: Path, now: int) -> tuple[dict[str, JobState], set[str]]:
    jobs: dict[str, JobState] = {}
    old: set[str] = set()
    for line in _read(legacy_state / "known_jobs").splitlines():
        j, s, fl, t, tg, p = (line.split("|", 5) + [""] * 6)[:6]
        if not s and " " in j:
            j, s = j.split(" ", 1)
            s = canonical_state(s.strip())
            if s not in ("PENDING", "RUNNING") and s not in TERMINAL:
                s = "RUNNING"
            old.add(j)
        if not j or not s:
            continue
        jobs[j] = JobState(
            state=s, flags={f for f in fl.split(",") if f}, time=int(t) if t.isdecimal() else now,
            tags=tg.split(), pend_since=int(p) if p.isdecimal() else None)
        if "pend" in jobs[j].flags:
            jobs[j].flags.discard("pend")
            jobs[j].pend_at = now
    return jobs, old


def _job_files(legacy_state: Path, jid: str, js: JobState) -> None:
    parts = _read(legacy_state / "jobs" / f"{jid}.rate").strip().rsplit("|", 2)
    if len(parts) == 3 and parts[1].isdecimal() and parts[2].isdecimal():
        js.rate = (parts[0], int(parts[1]), int(parts[2]))
    slow = legacy_state / "jobs" / f"{jid}.slow"
    if slow.is_file() and slow.stat().st_size > 0:
        text = _read(slow).strip()
        js.slow_at = int(text) if text.isdecimal() else int(slow.stat().st_mtime)
    out, _, err = _read(legacy_state / "jobs" / jid).strip().partition("|")
    if out or err:
        js.paths = (out, err)


def _merge_index_counts(cfg: Config, counts: dict[str, dict[str, int]]) -> None:
    idx = open_index(cfg)
    idx.refresh(cfg.home)
    seen: dict[str, dict[str, int]] = {}
    for ev in idx.events():
        by_state = seen.setdefault(str(ev.get("jobid")), {})
        state = str(ev.get("state"))
        by_state[state] = by_state.get(state, 0) + 1
    for jid, by_state in seen.items():
        merged = counts.setdefault(jid, {})
        for state, n in by_state.items():
            merged[state] = max(merged.get(state, 0), n)


def _build_state(cfg: Config, legacy_state: Path, counts: dict[str, dict[str, int]],
                 report: list[str], force: bool = False) -> None:
    now = fsutil.now()
    jobs, old = _known_jobs(legacy_state, now)
    if force:
        _merge_index_counts(cfg, counts)
    for jid, js in jobs.items():
        js.counts = counts.get(jid, {})
        if jid not in old:
            _job_files(legacy_state, jid, js)
            if "slow" in js.flags and js.slow_at is None:
                js.slow_at = now
    st = CollectorState(jobs=jobs)
    for line in _read(legacy_state / "slow_nodesets").splitlines():
        t, _, rest = line.partition("|")
        jid, _, nodes = rest.partition("|")
        if t.isdecimal() and jid:
            st.slow_nodesets.append((int(t), jid, nodes.split()))
    st.last_poll = _read(legacy_state / "last_poll").strip() or None
    save_state(cfg.home, st)
    report.append(f"collector state: {len(jobs)} jobs ({len(old)} in the pre-0.3 format, state only), "
                  f"{len(st.slow_nodesets)} slow node sets")


def _shell_value(raw: str) -> str:
    raw = raw.strip()
    value = _unquote(raw)
    if raw[:1] == "'":
        return value
    home = os.environ.get("HOME", "")
    value = value.replace("${HOME}", home).replace("$HOME", home)
    return home + value[1:] if value == "~" or value.startswith("~/") else value


def _config_toml(legacy_config: Path, report: list[str]) -> str | None:
    found: dict[str, str] = {}
    left: list[str] = []
    for line in _read(legacy_config).splitlines():
        line = line.strip()
        if line.startswith("export "):
            line = line[7:].lstrip()
        key, sep, raw = line.partition("=")
        key = key.strip()
        if not sep or not key.startswith("MDWATCH_"):
            continue
        name = key[8:].lower()
        if name in SETTINGS:
            found[name] = _shell_value(raw)
        elif key not in left:
            left.append(key)
    out = ["# migrated from " + str(legacy_config)]
    for name, value in found.items():
        typ = SETTINGS[name][0]
        try:
            typed = value if typ is str else typ(value)
        except ValueError:
            left.append(f"MDWATCH_{name.upper()}")
            continue
        out.append(f"{name} = {scheduler.toml_value(typed)}")
    if left:
        report.append("left in config.env (not settings of the Python collector, or not valid): " + ", ".join(left))
    return "\n".join(out) + "\n" if len(out) > 1 else None


def _write_toml(cfg: Config, legacy_config: Path, report: list[str]) -> None:
    text = _config_toml(legacy_config, report)
    toml = cfg.home / "config.toml"
    if text is None:
        return
    current = _read(toml)
    if any(ln.strip() and not ln.lstrip().startswith("#") for ln in current.splitlines()):
        report.append(f"{toml} already has settings; not overwritten")
        return
    fsutil.atomic_write(toml, text)
    report.append(f"config.toml: {len(text.splitlines()) - 1} settings from {legacy_config}")


def migrate(cfg: Config, legacy_state: Path, legacy_config: Path, bin_path: Path,
            force: bool = False) -> list[str]:
    if not legacy_state.is_dir():
        raise MigrateError(f"no legacy state at {legacy_state}")
    if legacy_state.resolve() == cfg.home.resolve():
        raise MigrateError("the legacy state dir is the new home")
    report: list[str] = []
    with _legacy_lock(legacy_state):
        if (cfg.home / "collector" / "state.json").exists() and not force:
            raise MigrateError(f"{cfg.home} already holds Python-collector state; use --force to redo the migration")
        counts = _copy_events(cfg, legacy_state, report)
        _build_state(cfg, legacy_state, counts, report, force)
        (cfg.home / "logs").mkdir(parents=True, exist_ok=True)
        _copy_new(legacy_state / "intent", cfg.home / "intent")
        warnings = legacy_state / "warnings.log"
        if warnings.is_file():
            shutil.copy2(warnings, cfg.home / "logs" / "warnings.log")
        config_dir = legacy_config.parent
        hooks = _copy_new(config_dir / "hooks.d", cfg.home / "hooks.d")
        probes = _copy_new(config_dir / "probes.d", cfg.home / "probes")
        report.append(f"hooks: {hooks} copied; probes: {probes} copied (existing files kept)")
        _write_toml(cfg, legacy_config, report)
        _remember_legacy(cfg, legacy_state, legacy_config, bin_path)
        fsutil.atomic_write(legacy_state / "migrated", f"{bin_path}\n")
        fsutil.atomic_write(cfg.home / "migrated", f"{bin_path}\n")
        try:
            report.append(scheduler.install(cfg, bin_path))
        except scheduler.NoScheduler as e:
            report.append(f"scheduler: {e}")
        wait = 2 * int(cfg.get("interval"))
        sys.stderr.write(f"waiting {wait}s for other login nodes to see the switch\n")
        _settle(wait)
    report.append(f"the bash collector now forwards to {bin_path}; the legacy state in {legacy_state} is kept; "
                  "undo with: mdwatch migrate --back")
    return report


def _remember_legacy(cfg: Config, legacy_state: Path, legacy_config: Path, bin_path: Path) -> None:
    path = cfg.home / "migrated_from"
    try:
        previous = json.loads(path.read_text()).get("legacy_bin", "")
    except (OSError, ValueError, AttributeError):
        previous = ""
    current = scheduler.current_bin()
    if not current or Path(current).resolve() == bin_path.resolve():
        current = previous or scheduler.which_other(bin_path)
    fsutil.atomic_write(path, json.dumps({
        "legacy_bin": current, "legacy_state": str(legacy_state), "legacy_config": str(legacy_config)}) + "\n")


def migrate_back(cfg: Config) -> list[str]:
    try:
        origin = json.loads((cfg.home / "migrated_from").read_text())
        legacy_state, legacy_bin = Path(origin["legacy_state"]), origin.get("legacy_bin", "")
    except (OSError, ValueError, KeyError, TypeError):
        raise MigrateError(f"{cfg.home} was not migrated from the bash collector (no migrated_from)") from None
    report: list[str] = []
    with _legacy_lock(legacy_state):
        (legacy_state / "migrated").unlink(missing_ok=True)
        (cfg.home / "migrated").unlink(missing_ok=True)
        if legacy_bin and os.access(legacy_bin, os.X_OK):
            try:
                report.append(scheduler.install(cfg, Path(legacy_bin)))
            except scheduler.NoScheduler as e:
                report.append(f"scheduler: {e}")
        else:
            report.append(f"the bash collector script is not known or not executable ({legacy_bin or 'unset'}); "
                          "point the scheduler at it with: <bash-collector mdwatch> install")
    report.append(f"events since the migration stay in {cfg.home}; the bash collector will not see them")
    report.append(f"the legacy state in {legacy_state} was not touched")
    return report


def cmd_migrate(cfg: Config, args) -> int:
    argv = list(args.args)
    back, force, src = "--back" in argv, "--force" in argv, None
    rest = [a for a in argv if a not in ("--back", "--force")]
    if rest and rest[0] == "--from" and len(rest) == 2:
        src = Path(rest[1])
    elif rest:
        sys.stderr.write("usage: mdwatch migrate [--from DIR] [--force] | --back\n")
        return 2
    user_home = Path(os.environ.get("HOME") or Path.home())
    legacy_state = src or Path(os.environ.get("MDWATCH_STATE_DIR") or user_home / ".local/state/mdwatch")
    legacy_config = Path(os.environ.get("MDWATCH_CONFIG") or user_home / ".config/mdwatch/config.env")
    try:
        lines = (migrate_back(cfg) if back
                 else migrate(cfg, legacy_state, legacy_config, scheduler.self_path(), force))
    except MigrateError as e:
        sys.stderr.write(f"mdwatch: {e}\n")
        return 1
    except OSError as e:
        if (legacy_state / "migrated").exists():
            sys.stderr.write(f"mdwatch migrate: failed: {e}; the switch marker is already written, so the bash collector "
                             "forwards to the new install but the scheduler was not installed. Run mdwatch install, or undo with "
                             "mdwatch migrate --back.\n")
        else:
            sys.stderr.write(f"mdwatch migrate: failed: {e}; nothing was switched (the bash-collector install is still active). "
                             "Fix it and rerun, adding --force if collector/state.json exists.\n")
        return 1
    for line in lines:
        print(line)
    return 0
