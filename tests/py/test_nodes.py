import json
import os

from mdwatch import nodes
from mdwatch.fsutil import iso

T0 = 1_800_000_000


def ev(jobid, state, t, node):
    return {"id": f"{jobid}:{state}:{t}", "ts": iso(T0 + t), "jobid": jobid, "state": state, "node": node}


def script(tmp_path, body):
    p = tmp_path / "excl.sh"
    p.write_text("#!/bin/sh\n" + body)
    os.chmod(p, 0o755)
    return str(p)


def test_suspects_from_slow_and_node_fail():
    evs = [
        ev("1", "SLOW", 10, "a,b"), ev("2", "SLOW", 20, "b,c"), ev("3", "NODE_FAIL", 30, "d"),
        ev("4", "SLOW", -90 * 86400, "old"), ev("5", "STARTED", 40, "z"), ev("6", "SLOW", 50, ""),
    ]
    got = nodes.suspects(evs, {"c"}, T0 + 100, 14)
    assert [s["node"] for s in got] == ["d", "b", "a"]
    b = got[1]
    assert b["jobs"] == ["1", "2"] and b["states"] == ["SLOW"] and b["last_ts"] == iso(T0 + 20)


def test_excluded_cmd_tsv(cfg, tmp_path, monkeypatch):
    s = script(tmp_path, "printf 'n1\\tshared\\t-\\t-\\tdue\\tfailed jobs, reported healthy\\n"
                         "n2\\tjob\\tetna\\t2027-01\\tok\\t-\\nbroken line\\n'\n")
    monkeypatch.setenv("MDWATCH_EXCLUDED_CMD", s)
    from mdwatch.config import load_config

    entries, err = nodes.excluded(load_config())
    assert [e["node"] for e in entries] == ["n1", "n2"]
    assert entries[0] == {"node": "n1", "layer": "shared", "partition": "-", "recheck": "-",
                          "status": "due", "reason": "failed jobs, reported healthy"}
    assert "1 malformed line skipped" in err


def test_excluded_cmd_failure_and_timeout(tmp_path, monkeypatch, run, home):
    from mdwatch.config import load_config

    monkeypatch.setenv("MDWATCH_HOME", str(home))
    monkeypatch.setenv("MDWATCH_EXCLUDED_CMD", script(tmp_path, "echo oops >&2\nexit 1\n"))
    entries, err = nodes.excluded(load_config())
    assert entries == [] and err.startswith("excluded_cmd failed: ")
    monkeypatch.setenv("MDWATCH_EXCLUDED_CMD", script(tmp_path, "sleep 5\n"))
    monkeypatch.setenv("MDWATCH_PROBE_TIMEOUT", "1")
    entries, err = nodes.excluded(load_config())
    assert entries == [] and "timed out" in err


def test_nodes_cli_survives_failing_cmd(tmp_path, monkeypatch, run):
    monkeypatch.setenv("MDWATCH_EXCLUDED_CMD", script(tmp_path, "exit 1\n"))
    r = run("nodes", "--json")
    assert r.returncode == 0
    out = json.loads(r.stdout)
    assert out["excluded"] == [] and out["excluded_error"].startswith("excluded_cmd failed")
    assert out["suspects"] == [] and out["suspect_days"] == 14
    r = run("nodes")
    assert r.returncode == 0 and "excluded_cmd failed" in r.stdout


def test_excluded_cmd_timeout_kills_children(tmp_path, monkeypatch, home):
    import time

    from mdwatch.config import load_config

    monkeypatch.setenv("MDWATCH_HOME", str(home))
    monkeypatch.setenv("MDWATCH_EXCLUDED_CMD", script(tmp_path, "sleep 100 &\nwait\n"))
    monkeypatch.setenv("MDWATCH_PROBE_TIMEOUT", "1")
    t = time.monotonic()
    entries, err = nodes.excluded(load_config())
    assert entries == [] and "timed out" in err and time.monotonic() - t < 3


def test_suspects_event_without_ts():
    got = nodes.suspects([{"id": "x", "jobid": "1", "state": "SLOW", "node": "a"}], set(), T0, 14)
    assert [s["node"] for s in got] == ["a"]
