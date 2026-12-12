import json
import time
from unittest.mock import ANY

from mdwatch.emit import Emitter
from mdwatch.journal import journal_files, read_from


def test_event_file_format(cfg, journal):
    p = Emitter(cfg, journal, 1).emit("7", 'a "b"', "STARTED", 1, {"node": "n1", "empty": ""})
    assert json.loads(p.read_text()) == {"timestamp": ANY, "cluster": "local", "user": "tester", "jobid": "7",
                                         "name": 'a "b"', "state": "STARTED", "node": "n1"}
    assert list(json.loads(p.read_text()))[:6] == ["timestamp", "cluster", "user", "jobid", "name", "state"]
    assert p.read_text().startswith('{\n  "timestamp": "')


def test_journal_record(cfg, journal):
    Emitter(cfg, journal, 5).emit("7", "j", "FAILED", 2, {"node": "n1"})
    rec, _ = read_from(journal_files(cfg.home)[0], 0)
    rec = rec[0]
    assert (rec["kind"], rec["id"], rec["collector_epoch"]) == ("job_event", "local:7:FAILED:2", 5)
    assert (rec["jobid"], rec["state"], rec["node"]) == ("7", "FAILED", "n1")


def test_hook_state_filter_and_env(cfg, journal, tmp_path):
    cfg.hooks_dir.mkdir(parents=True)
    out = tmp_path / "out"
    for name, states in (("a", "FAILED"), ("b", "")):
        hook = cfg.hooks_dir / name
        hook.write_text(f"#!/bin/sh\n# mdwatch-states: {states}\n"
                        f'{{ echo "$MDWATCH_EVENT_FILE"; cat; }} > {out}.{name}\n')
        hook.chmod(0o755)
    p = Emitter(cfg, journal, 1).emit("7", "j", "STARTED", 1, {})
    for _ in range(100):
        if (tmp_path / "out.b").exists() and (tmp_path / "out.b").stat().st_size:
            break
        time.sleep(0.05)
    lines = (tmp_path / "out.b").read_text().splitlines()
    assert lines[0] == str(p)
    assert json.loads("\n".join(lines[1:]))["state"] == "STARTED"
    assert not (tmp_path / "out.a").exists()


def test_hook_sees_hook_env(cfg, journal, tmp_path):
    import dataclasses

    cfg = dataclasses.replace(cfg, hook_env={"OPENCODE_BIN": "/x/oc", "MDWATCH_HOME": "ignored", "MDWATCH_NTFY_URL": "u2"})
    cfg.values["ntfy_topic"] = "t1"
    cfg.hooks_dir.mkdir(parents=True)
    hook = cfg.hooks_dir / "h"
    hook.write_text(f'#!/bin/sh\necho "$OPENCODE_BIN $MDWATCH_HOME $MDWATCH_NTFY_TOPIC $MDWATCH_NTFY_URL" > {tmp_path}/out\n')
    hook.chmod(0o755)
    Emitter(cfg, journal, 1).emit("7", "j", "STARTED", 1, {})
    assert _wait(tmp_path / "out")
    assert (tmp_path / "out").read_text() == f"/x/oc {cfg.home} t1 u2\n"


def _hook(cfg, name, out):
    cfg.hooks_dir.mkdir(parents=True, exist_ok=True)
    hook = cfg.hooks_dir / name
    hook.write_text(f"#!/bin/sh\ntouch {out}\n")
    hook.chmod(0o755)


def _wait(path):
    for _ in range(100):
        if path.exists():
            return True
        time.sleep(0.05)
    return False


def test_journal_failure_does_not_stop_hooks(cfg, journal, tmp_path, monkeypatch, capsys):
    def boom(*a, **k):
        raise OSError("nfs")

    monkeypatch.setattr(type(journal), "append", boom)
    _hook(cfg, "a", tmp_path / "ran")
    p = Emitter(cfg, journal, 1).emit("7", "j", "STARTED", 1, {})
    assert p.exists() and _wait(tmp_path / "ran")
    cap = capsys.readouterr()
    assert "journal write failed for 7 STARTED" in cap.err and f"event: {p}" in cap.out


def test_hook_launch_failure_continues(cfg, journal, tmp_path, monkeypatch, capsys):
    import subprocess

    _hook(cfg, "a", tmp_path / "ra")
    _hook(cfg, "b", tmp_path / "rb")
    real = subprocess.Popen

    def popen(cmd, *a, **k):
        if cmd[-1].endswith("/a"):
            raise FileNotFoundError("timeout")
        return real(cmd, *a, **k)

    monkeypatch.setattr(subprocess, "Popen", popen)
    Emitter(cfg, journal, 1).emit("7", "j", "STARTED", 1, {})
    assert _wait(tmp_path / "rb") and not (tmp_path / "ra").exists()
    assert "failed to start" in capsys.readouterr().err
