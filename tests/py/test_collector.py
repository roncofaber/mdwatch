from mdwatch.collector import run_pass
from mdwatch.config import load_config
from mdwatch.fsutil import now as fsutil_now
from mdwatch.index import open_index

RUNNING = "101|RUNNING|sim|n1|5:00|1:00:00|/w|None||(null)\n"


def events(cfg):
    return [e["state"] for e in open_index(cfg).events()]


def test_two_collectors_one_event_each(home, fake_slurm, monkeypatch, cfg):
    monkeypatch.setenv("MDWATCH_NOW", "1800000000")
    (fake_slurm / "squeue.txt").write_text(RUNNING)
    state = home / "collector/state.json"
    for host, now in (("a", "1800000000"), ("b", "1800000300")):
        monkeypatch.setenv("MDWATCH_HOSTNAME", host)
        monkeypatch.setenv("MDWATCH_NOW", now)
        if state.exists():
            state.write_text('{"jobs": {}}')
        run_pass(load_config())
    ids = [e[0] for e in open_index(load_config()).db.execute("select id from records where kind='job_event'")]
    assert ids == ["local:101:STARTED:1"]
    assert events(load_config()) == ["STARTED"]


def test_stale_pass_stops_when_lease_is_lost(home, fake_slurm, cfg, monkeypatch, capsys):
    monkeypatch.setenv("MDWATCH_NTFY_TOPIC", "t")
    monkeypatch.setenv("MDWATCH_NTFY_STATES", "STARTED")
    import json

    from mdwatch import collector

    monkeypatch.setenv("MDWATCH_HOSTNAME", "a")
    (fake_slurm / "squeue.txt").write_text(RUNNING + "102|RUNNING|sim|n1|5:00|1:00:00|/w|None||(null)\n")

    def steal(ctx, row, js):
        lease = json.loads((home / "lease").read_text())
        (home / "lease").write_text(json.dumps({**lease, "host": "b", "epoch": lease["epoch"] + 1}))

    monkeypatch.setattr(collector, "check_running", steal)
    assert run_pass(load_config()) == 0
    assert "lease lost to b" in capsys.readouterr().err
    assert [e["jobid"] for e in open_index(load_config()).events()] == ["101"]
    assert not (home / "collector/state.json").exists()
    log = (fake_slurm / "curl.log").read_text()
    assert "job 101" in log and "job 102" not in log


def test_lost_state_does_not_reannounce(home, fake_slurm, cfg):
    (fake_slurm / "squeue.txt").write_text(RUNNING)
    run_pass(cfg)
    (home / "collector/state.json").write_text("{")
    run_pass(cfg)
    assert events(cfg) == ["STARTED"]
    assert list((home / "collector").glob("state.json.bad-*"))


def test_lease_held_by_other_host(home, fake_slurm, monkeypatch, capsys, cfg):
    (fake_slurm / "squeue.txt").write_text(RUNNING)
    monkeypatch.setenv("MDWATCH_HOSTNAME", "a")
    run_pass(load_config())
    monkeypatch.setenv("MDWATCH_HOSTNAME", "b")
    assert run_pass(load_config()) == 0
    assert "lease held by a" in capsys.readouterr().out
    assert (home / "hosts" / "b").read_text().strip().isdigit()


def test_state_saved_when_a_pass_fails(home, fake_slurm, cfg, monkeypatch):
    import pytest

    from mdwatch import collector

    (fake_slurm / "squeue.txt").write_text(RUNNING + "102|RUNNING|sim|n1|5:00|1:00:00|/w|None||(null)\n")
    with monkeypatch.context() as m:
        m.setattr(collector, "_prune", lambda *a: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            run_pass(cfg)
    assert "101" in (home / "collector/state.json").read_text()
    run_pass(cfg)
    assert sorted(e["jobid"] for e in open_index(load_config()).events()) == ["101", "102"]


def test_reseed_restores_spell_flags(home, fake_slurm, cfg):
    from mdwatch.collector import load_state

    (fake_slurm / "squeue.txt").write_text(RUNNING)
    run_pass(cfg)
    from mdwatch.emit import Emitter
    from mdwatch.journal import Journal

    em = Emitter(cfg, Journal(home, "x"), 1)
    em.emit("101", "sim", "NEAR_TIMEOUT", 1, {})
    em.emit("101", "sim", "SLOW", 1, {})
    (home / "collector/state.json").unlink()
    js = load_state(home, open_index(cfg)).jobs["101"]
    assert js.state == "RUNNING" and js.flags == {"near"} and js.slow_at is not None


def test_failing_job_does_not_stop_the_others(home, fake_slurm, cfg, monkeypatch, capsys):
    from mdwatch import collector

    (fake_slurm / "squeue.txt").write_text(RUNNING + "102|RUNNING|sim|n1|5:00|1:00:00|/w|None||(null)\n")
    monkeypatch.setattr(collector, "check_running", lambda ctx, row, js: 1 / 0 if row.jobid == "101" else None)
    assert run_pass(cfg) == 0
    assert "job 101: check failed: ZeroDivisionError" in capsys.readouterr().err
    assert sorted(e["jobid"] for e in open_index(cfg).events()) == ["101", "102"]


def test_reseed_keeps_live_jobs_older_than_keep_hours(home, fake_slurm, cfg, monkeypatch):
    from mdwatch.collector import load_state
    from mdwatch.emit import Emitter
    from mdwatch.journal import Journal

    em = Emitter(cfg, Journal(home, "x"), 1)
    em.emit("101", "sim", "STARTED", 1, {})
    em.emit("102", "sim", "FINISHED", 1, {})
    monkeypatch.setenv("MDWATCH_NOW", str(fsutil_now() + 30 * 86400))
    jobs = load_state(home, open_index(cfg), 48).jobs
    assert set(jobs) == {"101"}


PENDING = "301|PENDING|stuck||0:00|1:00:00|/w|Priority||mdwatch:pend_warn=1m\n"


def _pend_polls(monkeypatch, cfg, times):
    for t in times:
        monkeypatch.setenv("MDWATCH_NOW", str(t))
        run_pass(load_config())
    return [e for e in open_index(load_config()).events() if e["state"] == "PENDING_TOO_LONG"]


def test_pending_too_long_repeats_with_check_output(home, fake_slurm, cfg, monkeypatch, tmp_path):
    check = tmp_path / "where"
    check.write_text("#!/bin/sh\necho \"job $1 fits on n9\"\necho 'and n10'\n")
    check.chmod(0o755)
    monkeypatch.setenv("MDWATCH_PEND_CHECK", str(check))
    monkeypatch.setenv("MDWATCH_NTFY_TOPIC", "t")
    monkeypatch.setenv("MDWATCH_NTFY_STATES", "PENDING_TOO_LONG")
    (fake_slurm / "squeue.txt").write_text(PENDING)
    t0 = 1800000000
    evs = _pend_polls(monkeypatch, cfg, [t0, t0 + 120, t0 + 120 + 3 * 3600 - 60])
    assert [(e["repeat"], e["pend_check"]) for e in evs] == [("0", "job 301 fits on n9; and n10")]
    evs = _pend_polls(monkeypatch, cfg, [t0 + 120 + 3 * 3600])
    assert [e["repeat"] for e in evs] == ["0", "1"]
    ids = [r[0] for r in open_index(load_config()).db.execute("select id from records where kind='job_event'")]
    assert "local:301:PENDING_TOO_LONG:2" in ids
    assert "| job 301 fits on n9; and n10" in (fake_slurm / "curl.log").read_text()


def test_pend_repeat_zero_warns_once(home, fake_slurm, cfg, monkeypatch):
    monkeypatch.setenv("MDWATCH_PEND_REPEAT", "0")
    (fake_slurm / "squeue.txt").write_text(PENDING)
    t0 = 1800000000
    assert len(_pend_polls(monkeypatch, cfg, [t0, t0 + 120, t0 + 100 * 3600])) == 1


def test_pend_at_survives_reseed(home, fake_slurm, cfg, monkeypatch):
    import json

    from mdwatch.collector import load_state

    (fake_slurm / "squeue.txt").write_text(PENDING)
    t0 = 1800000000
    _pend_polls(monkeypatch, cfg, [t0, t0 + 120])
    state = home / "collector/state.json"
    assert json.loads(state.read_text())["jobs"]["301"]["pend_at"] == t0 + 120
    state.unlink()
    assert load_state(home, open_index(cfg)).jobs["301"].pend_at is not None
    state.write_text('{"jobs": {"301": {"state": "PENDING", "time": 55}}}')
    js = load_state(home, open_index(cfg)).jobs["301"]
    assert (js.pend_at, js.flags, js.tags, js.rate, js.paths, js.counts) == (None, set(), [], None, None, {})


def test_pend_since_survives_reseed(home, fake_slurm, cfg, monkeypatch):
    from mdwatch.collector import load_state

    (fake_slurm / "squeue.txt").write_text(PENDING)
    t0 = 1800000000
    _pend_polls(monkeypatch, cfg, [t0, t0 + 120])
    (home / "collector/state.json").unlink()
    js = load_state(home, open_index(cfg)).jobs["301"]
    assert js.pend_since is not None and abs(js.pend_since - t0) < 5


def test_silent_host_is_journaled(home, fake_slurm, monkeypatch, cfg):
    monkeypatch.setenv("MDWATCH_HOSTNAME", "a")
    monkeypatch.setenv("MDWATCH_NOW", "1800000000")
    (home / "hosts").mkdir(parents=True)
    (home / "hosts" / "b").write_text("1799990000\n")
    run_pass(load_config())
    recs = open_index(load_config()).records("host_event")
    assert [(r["host_name"], r["state"]) for r in recs] == [("b", "HOST_DOWN")]
    (home / "hosts" / "b").write_text("1800000000\n")
    run_pass(load_config())
    recs = open_index(load_config()).records("host_event")
    assert [r["state"] for r in recs] == ["HOST_DOWN", "HOST_BACK"]


def test_probe_timeout_drops_a_cut_last_line(cfg, tmp_path, monkeypatch):
    import os

    from mdwatch.rate import run_probe

    probes = tmp_path / "probes"
    probes.mkdir()
    p = probes / "cut"
    p.write_text("#!/bin/sh\nprintf 'log=/x\\nstep=100\\nstep=12'\nsleep 30\n")
    os.chmod(p, 0o755)
    monkeypatch.setenv("MDWATCH_PROBES_DIR", str(probes))
    monkeypatch.setenv("MDWATCH_PROBE_TIMEOUT", "1")
    assert run_probe(load_config(), "cut", "progress", [], {}) == [("log", "/x"), ("step", "100")]


def test_held_ack_silences_unchanged_pending_repeats(home, fake_slurm, cfg, monkeypatch, tmp_path):
    from mdwatch import attention

    check = tmp_path / "where"
    check.write_text("#!/bin/sh\necho 'no partition fits'\n")
    check.chmod(0o755)
    monkeypatch.setenv("MDWATCH_PEND_CHECK", str(check))
    (fake_slurm / "squeue.txt").write_text(PENDING)
    t0 = 1800000000
    _pend_polls(monkeypatch, cfg, [t0, t0 + 120])
    assert attention.ack(load_config(), ["301:PENDING_TOO_LONG"], "me", "nothing to do", "resolved") == 0
    assert len(_pend_polls(monkeypatch, cfg, [t0 + 120 + 3 * 3600])) == 1
    check.write_text("#!/bin/sh\necho 'fits on etna1'\n")
    evs = _pend_polls(monkeypatch, cfg, [t0 + 120 + 6 * 3600])
    assert [e["pend_check"] for e in evs] == ["no partition fits", "fits on etna1"]
