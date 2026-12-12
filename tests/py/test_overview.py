import json
import os

from mdwatch import fsutil, overview

KEYS = {"version", "generated", "settings", "health", "attention", "campaigns", "other_jobs",
        "nodes", "agents"}


def test_snapshot_empty_home(cfg, fake_slurm, run):
    snap = overview.snapshot(cfg)
    assert KEYS <= snap.keys()
    assert snap["campaigns"] == [] and snap["other_jobs"] == {} and snap["agents"] == []
    assert json.loads(json.dumps(snap))["settings"]["attention_days"] == 14
    r = run("top", "--json")
    assert r.returncode == 0 and KEYS <= json.loads(r.stdout).keys()
    r = run("top")
    assert r.returncode == 0 and "ATTENTION" in r.stdout and "AGENTS" in r.stdout


def test_collector_silent_item(cfg, fake_slurm):
    first = overview.snapshot(cfg)["attention"][0]
    assert first["id"] == "collector" and first["state"] == "COLLECTOR_SILENT"
    assert first["open"] and first["escalated"]


def test_collector_ok_with_lease_and_fresh_host(cfg, fake_slurm):
    now = fsutil.now()
    (cfg.home / "hosts").mkdir(parents=True)
    (cfg.home / "hosts" / "n1").write_text(f"{now}\n")
    (cfg.home / "lease").write_text(json.dumps({"host": "n1", "pid": 1, "epoch": 3, "expires": now + 120}))
    h = overview.health(cfg, now)
    assert h["collector_ok"] and h["lease"]["host"] == "n1" and h["silent"] == []
    assert overview.snapshot(cfg)["attention"] == []


def test_top_once_sections(cfg, fake_slurm, journal, tmp_path, monkeypatch, capsys):
    from mdwatch import campaigns

    wd = tmp_path / "scratch" / "run1"
    wd.mkdir(parents=True)
    campaigns.add(cfg.home, "ciwe", [str(tmp_path / "scratch")], "")
    for state, extra in (("SUBMITTED", {}), ("STARTED", {}),
                         ("SLOW", {"rate": "6.4", "node": "n0013.etna0"})):
        journal.append("job_event", {"jobid": "5", "state": state, "name": "r1", "workdir": str(wd),
                                     "tags": ["rate=70"], **extra})
    journal.append("job_event", {"jobid": "6", "state": "STARTED", "name": "other", "workdir": "/elsewhere"})
    script = tmp_path / "excl.sh"
    script.write_text("#!/bin/sh\nprintf 'n9\\tshared\\t-\\t-\\tdue\\tbad\\n'\n")
    os.chmod(script, 0o755)
    monkeypatch.setenv("MDWATCH_EXCLUDED_CMD", str(script))
    from mdwatch.config import load_config

    assert overview.cmd_top(load_config(), type("A", (), {"args": ["--once"]})()) == 0
    out = capsys.readouterr().out
    for want in ("ATTENTION", "5:SLOW", "ciwe", "running 1", "6.4/70", "suspect n0013.etna0",
                 "excluded 1 (1 due)", "other jobs", "AGENTS"):
        assert want in out, want


def test_status_unchanged(run):
    keys = set(json.loads(run("status", "--json").stdout))
    assert {"version", "hosts", "lease", "warnings", "known_jobs", "settings", "index"} <= keys


def test_host_stale_zero_turns_heartbeat_check_off(cfg, fake_slurm, monkeypatch):
    now = fsutil.now()
    (cfg.home / "hosts").mkdir(parents=True)
    (cfg.home / "hosts" / "n1").write_text(f"{now - 90}\n")
    (cfg.home / "lease").write_text(json.dumps({"host": "n1", "pid": 1, "epoch": 3, "expires": now + 120}))
    monkeypatch.setenv("MDWATCH_HOST_STALE", "0")
    from mdwatch.config import load_config

    c = load_config()
    h = overview.health(c, now)
    assert h["collector_ok"] and h["silent"] == []
    (cfg.home / "lease").write_text(json.dumps({"host": "n1", "pid": 1, "epoch": 3, "expires": now - 5}))
    assert not overview.health(c, now)["collector_ok"]


def test_top_header_prints_host_stale(cfg, fake_slurm):
    assert "host_stale 15" in overview.render(overview.snapshot(cfg))
