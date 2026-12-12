import fcntl
import json
import os
import time

import pytest

from mdwatch import migrate as migrate_mod
from mdwatch import scheduler
from mdwatch.cli import main
from mdwatch.collector import load_state, run_pass
from mdwatch.config import load_config
from mdwatch.index import open_index
from mdwatch.migrate import MigrateError, migrate, migrate_back

NOW = int(time.time())
MTIME = NOW - 3600


@pytest.fixture
def sched(tmp_path, monkeypatch):
    bindir, state = tmp_path / "schedbin", tmp_path / "sched"
    bindir.mkdir()
    state.mkdir()
    (bindir / "crontab").write_text(
        '#!/usr/bin/env bash\nf="$SCHED/cron"\n'
        'if [[ "$1" == -l ]]; then [[ -e "$SCHED/flaky" ]] && { echo "boom" >&2; exit 1; }\n'
        '[[ -f $f ]] && { cat "$f"; exit 0; }; echo "no crontab for x" >&2; exit 1; fi\n'
        '[[ -e "$SCHED/deny" ]] && exit 1\ncat > "$f"\n')
    (bindir / "systemctl").write_text(
        '#!/usr/bin/env bash\necho "$*" >> "$SCHED/systemctl.log"\n'
        'case "$2" in is-enabled) [[ -e "$SCHED/enabled" ]] || exit 1;; '
        'enable) touch "$SCHED/enabled";; disable) rm -f "$SCHED/enabled";; esac\n')
    for f in bindir.iterdir():
        f.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bindir}:{os.environ['PATH']}")
    monkeypatch.setenv("SCHED", str(state))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "userhome/.config"))
    return state


@pytest.fixture
def legacy(tmp_path):
    state = tmp_path / "legacy"
    for d in ("events", "jobs", "intent"):
        (state / d).mkdir(parents=True)
    ev = state / "events/2026-01-01T000000Z_1100_STARTED.json"
    ev.write_text(json.dumps({"timestamp": "2026-01-01T00:00:00Z", "cluster": "local", "user": "tester",
                              "jobid": "1100", "name": "sim", "state": "STARTED"}))
    os.utime(ev, (MTIME, MTIME))
    slow = state / "events/2026-01-01T010000Z_1102_SLOW.json"
    slow.write_text(json.dumps({"timestamp": "2026-01-01T01:00:00Z", "jobid": "1102", "name": "x", "state": "SLOW"}))
    (state / "known_jobs").write_text(
        f"1100 RUNNING\n1101 FINISHED\n1102|PENDING|pend,slow|{NOW}|stall=5 rate=2|90\n"
        f"1103|RUNNING||{NOW}||\n")
    (state / "jobs/1102.rate").write_text("/w/log.lammps|1000|500\n")
    (state / "jobs/1102.slow").write_text("1234\n")
    (state / "jobs/1100.rate").write_text("/w/old|1|1\n")
    (state / "slow_nodesets").write_text("1700000000|1102|n1 n2\n")
    (state / "last_poll").write_text("2026-01-01T00:00:00\n")
    (state / "intent/1102").write_text("1|why\n")
    (state / "warnings.log").write_text("w1\n")
    conf = tmp_path / "userhome/.config/mdwatch"
    (conf / "hooks.d").mkdir(parents=True)
    (conf / "hooks.d/10-x.sh").write_text("#!/bin/sh\n")
    (conf / "hooks.d/10-x.sh").chmod(0o755)
    (conf / "probes.d").mkdir()
    (conf / "probes.d/p").write_text("probe\n")
    (conf / "config.env").write_text(
        'MDWATCH_SLOW_CHECK="my check"\nexport MDWATCH_KEEP_HOURS=24\nMDWATCH_SLOW_REPEAT=1.5 # h\n'
        'MDWATCH_NTFY_TOPIC="t$HOME"\n'
        "MDWATCH_MYHOOK_KEY=1\n# MDWATCH_INTERVAL=5\n")
    return state


@pytest.fixture(autouse=True)
def settled(monkeypatch):
    waits = []
    monkeypatch.setattr(migrate_mod, "_settle", waits.append)
    return waits


@pytest.fixture
def newbin(tmp_path):
    p = tmp_path / "new-mdwatch"
    p.write_text("#!/bin/sh\n")
    p.chmod(0o755)
    return p


def go(cfg, legacy, tmp_path, newbin, **kw):
    return migrate(cfg, legacy, tmp_path / "userhome/.config/mdwatch/config.env", newbin, **kw)


def test_migrate_keeps_event_mtimes(cfg, legacy, sched, tmp_path, newbin):
    go(cfg, legacy, tmp_path, newbin)
    assert (cfg.home / "events/2026-01-01T000000Z_1100_STARTED.json").stat().st_mtime == MTIME
    ids = [r["id"] for r in (json.loads(ln) for f in (cfg.home / "journal").rglob("*.ndjson")
                             for ln in f.read_text().splitlines())]
    assert ids == ["legacy:2026-01-01T000000Z_1100_STARTED", "legacy:2026-01-01T010000Z_1102_SLOW"]


def test_migrate_reads_both_known_jobs_formats(cfg, legacy, sched, tmp_path, newbin):
    go(cfg, legacy, tmp_path, newbin)
    jobs = load_state(cfg.home, open_index(cfg)).jobs
    assert {j: s.state for j, s in jobs.items()} == {
        "1100": "RUNNING", "1101": "FINISHED", "1102": "PENDING", "1103": "RUNNING"}
    j = jobs["1102"]
    assert (j.flags, j.tags, j.pend_since, j.rate, j.slow_at, j.counts) == (
        {"slow"}, ["stall=5", "rate=2"], 90, ("/w/log.lammps", 1000, 500), 1234, {"SLOW": 1})
    assert j.pend_at is not None and jobs["1100"].pend_at is None
    assert jobs["1100"].rate is None and jobs["1100"].pend_since is None and jobs["1103"].pend_since is None


def test_migrate_then_watch_is_silent(cfg, legacy, sched, fake_slurm, tmp_path, newbin):
    go(cfg, legacy, tmp_path, newbin)
    (fake_slurm / "squeue.txt").write_text(
        "1100|RUNNING|sim|n1|5:00|1:00:00|/w|None||(null)\n1103|RUNNING|sim|n1|5:00|1:00:00|/w|None||(null)\n")
    before = sorted(p.name for p in (cfg.home / "events").iterdir())
    assert run_pass(load_config()) == 0
    assert sorted(p.name for p in (cfg.home / "events").iterdir()) == before


def test_migrate_writes_marker_toml_and_copies_config(cfg, legacy, sched, tmp_path, newbin):
    report = go(cfg, legacy, tmp_path, newbin)
    assert (legacy / "migrated").read_text().splitlines()[0] == str(newbin)
    assert (cfg.home / "config.toml").read_text().splitlines()[1:] == [
        'slow_check = "my check"', "keep_hours = 24", "slow_repeat = 1.5", f'ntfy_topic = "t{tmp_path}/userhome"']
    assert any("MDWATCH_MYHOOK_KEY" in ln for ln in report)
    assert (cfg.home / "hooks.d/10-x.sh").stat().st_mode & 0o111 and (cfg.home / "probes/p").is_file()
    assert (cfg.home / "logs/warnings.log").read_text() == "w1\n" and (cfg.home / "intent/1102").is_file()
    assert json.loads((cfg.home / "migrated_from").read_text())["legacy_state"] == str(legacy)
    assert load_config().get("slow_check") == "my check"
    assert f"* * * * * {newbin} watch # MDWATCH" in (sched / "cron").read_text()


def test_migrate_refuses_twice_without_force(cfg, legacy, sched, tmp_path, newbin):
    go(cfg, legacy, tmp_path, newbin)
    with pytest.raises(MigrateError):
        go(cfg, legacy, tmp_path, newbin)
    go(cfg, legacy, tmp_path, newbin, force=True)
    assert len(open_index(cfg).events()) == 2


def test_migrate_waits_for_a_running_legacy_pass(cfg, legacy, sched, tmp_path, newbin, monkeypatch):
    monkeypatch.setattr(migrate_mod, "LOCK_WAIT", 0.3)
    fd = os.open(legacy / "watch.lock", os.O_RDWR | os.O_CREAT)
    fcntl.flock(fd, fcntl.LOCK_EX)
    try:
        with pytest.raises(MigrateError):
            go(cfg, legacy, tmp_path, newbin)
    finally:
        os.close(fd)
    assert not (legacy / "migrated").exists() and not (cfg.home / "collector").exists()


def test_back_removes_marker_keeps_state_and_repoints(cfg, legacy, sched, tmp_path, newbin):
    old = tmp_path / "old-mdwatch"
    old.write_text("#!/bin/sh\n")
    old.chmod(0o755)
    (sched / "cron").write_text(f"MAILTO=x\n* * * * * {old} watch # MDWATCH\n")
    go(cfg, legacy, tmp_path, newbin)
    assert str(old) not in (sched / "cron").read_text()
    snapshot = sorted(p.name for p in legacy.rglob("*") if p.is_file())
    migrate_back(cfg)
    assert not (legacy / "migrated").exists()
    assert sorted(p.name for p in legacy.rglob("*") if p.is_file()) == [n for n in snapshot if n != "migrated"]
    assert (sched / "cron").read_text().splitlines() == ["MAILTO=x", f"* * * * * {old} watch # MDWATCH"]


def test_install_is_idempotent_and_falls_back_to_systemd(cfg, sched, tmp_path, monkeypatch):
    (sched / "deny").touch()
    (sched / "cron").write_text("0 * * * * other\n")
    monkeypatch.setenv("MDWATCH_SELF", str(tmp_path / "bin-mdwatch"))
    assert main(["install"]) == 0
    toml = cfg.home / "config.toml"
    toml.write_text("keep_hours = 1\n")
    hook = cfg.hooks_dir / "00-log-to-file.sh"
    hook.write_text("mine\n")
    assert main(["install"]) == 0
    assert toml.read_text() == "keep_hours = 1\n" and hook.read_text() == "mine\n"
    assert (sched / "cron").read_text() == "0 * * * * other\n"
    unit = tmp_path / "userhome/.config/systemd/user/mdwatch.service"
    assert f"ExecStart={tmp_path / 'bin-mdwatch'} watch" in unit.read_text()
    assert scheduler.active() == "systemd-timer"
    assert main(["remove"]) == 0 and not unit.exists() and scheduler.active() == "none"


def test_same_second_legacy_events_follow_the_job_lifecycle(cfg, legacy, sched, tmp_path, newbin):
    for state in ("SUBMITTED", "STARTED", "FINISHED"):
        (legacy / f"events/2026-01-01T020000Z_1105_{state}.json").write_text(json.dumps(
            {"timestamp": "2026-01-01T02:00:00Z", "jobid": "1105", "name": "x", "state": state}))
    go(cfg, legacy, tmp_path, newbin)
    idx = open_index(cfg)
    assert idx.latest_states()["1105"] == "FINISHED" and idx.latest_event("1105")["state"] == "FINISHED"
    rec = idx.db.execute("select ts from records where id like 'legacy:%1105_STARTED'").fetchone()[0]
    assert rec == "2026-01-01T02:00:00Z"
    epochs = [json.loads(ln)["collector_epoch"] for f in (cfg.home / "journal").rglob("*.ndjson")
              for ln in f.read_text().splitlines()]
    assert set(epochs) == {None}


def test_migrate_reports_an_os_error_and_a_flaky_crontab_is_not_overwritten(
        cfg, legacy, sched, tmp_path, newbin, capsys, monkeypatch):
    (sched / "cron").write_text("0 * * * * other\n")
    (sched / "flaky").touch()
    assert scheduler.install(cfg, newbin).startswith("systemd")
    assert (sched / "cron").read_text() == "0 * * * * other\n"
    monkeypatch.setattr(migrate_mod, "migrate", lambda *a, **k: (_ for _ in ()).throw(OSError(28, "No space left")))
    assert main(["migrate", "--from", str(legacy)]) == 1
    assert "nothing was switched" in capsys.readouterr().err


def test_migrate_holds_the_lock_for_twice_the_interval_after_the_marker(
        cfg, legacy, sched, tmp_path, newbin, monkeypatch, capsys):
    monkeypatch.setenv("MDWATCH_INTERVAL", "7")
    seen = []

    def settle(seconds):
        fd = os.open(legacy / "watch.lock", os.O_RDWR)
        try:
            with pytest.raises(BlockingIOError):
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            os.close(fd)
        seen.append((seconds, (legacy / "migrated").exists(), (cfg.home / "migrated").read_text()))

    monkeypatch.setattr(migrate_mod, "_settle", settle)
    go(load_config(), legacy, tmp_path, newbin)
    assert seen == [(14, True, f"{newbin}\n")]
    assert "waiting 14s for other login nodes to see the switch" in capsys.readouterr().err
    migrate_back(load_config())
    assert not (cfg.home / "migrated").exists()


def test_install_failure_after_the_marker_says_so(cfg, legacy, sched, tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(scheduler, "install", lambda *a: (_ for _ in ()).throw(OSError(13, "denied")))
    assert main(["migrate", "--from", str(legacy)]) == 1
    err = capsys.readouterr().err
    assert (legacy / "migrated").exists() and "forwards to the new install" in err and "nothing was switched" not in err


def test_force_after_back_keeps_counts_of_1_0_events(cfg, legacy, sched, tmp_path, newbin):
    from mdwatch.emit import Emitter
    from mdwatch.journal import Journal

    go(cfg, legacy, tmp_path, newbin)
    Emitter(cfg, Journal(cfg.home, "h"), 1).emit("1100", "sim", "STARTED", 2, {})
    migrate_back(cfg)
    go(load_config(), legacy, tmp_path, newbin, force=True)
    assert load_state(cfg.home, open_index(cfg)).jobs["1100"].counts["STARTED"] == 2
    assert load_state(cfg.home, open_index(cfg)).jobs["1100"].slow_at is None


def test_legacy_slow_flag_without_a_slow_file_gets_the_migration_time(cfg, legacy, sched, tmp_path, newbin):
    (legacy / "jobs/1102.slow").unlink()
    go(cfg, legacy, tmp_path, newbin)
    assert load_state(cfg.home, open_index(cfg)).jobs["1102"].slow_at >= NOW
