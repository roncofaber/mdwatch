from mdwatch.collector import run_pass
from mdwatch.config import load_config
from mdwatch.index import open_index

RUNNING = "101|RUNNING|sim|n1|5:00|1:00:00|/w|None||(null)\n"


def events(cfg):
    return [e["state"] for e in open_index(cfg).events()]


def test_two_collectors_one_event_each(home, fake_slurm, monkeypatch, cfg):
    monkeypatch.setenv("MDWATCH_NOW", "1800000000")
    monkeypatch.setenv("MDWATCH_HOSTNAME", "a")
    (fake_slurm / "squeue.txt").write_text(RUNNING)
    run_pass(load_config())
    state = home / "collector/state.json"
    saved = state.read_text()
    monkeypatch.setenv("MDWATCH_HOSTNAME", "b")
    monkeypatch.setenv("MDWATCH_NOW", "1800000300")
    state.write_text(saved)
    run_pass(load_config())
    ids = [e[0] for e in open_index(load_config()).db.execute("select id from records where kind='job_event'")]
    assert len(ids) == len(set(ids)) == 1
    assert events(load_config()) == ["STARTED"]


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
        m.setattr(collector, "check_running", lambda ctx, row, js: 1 / 0 if row.jobid == "102" else None)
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
