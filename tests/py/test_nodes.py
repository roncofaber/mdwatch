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
    got = nodes.suspects(evs, set(), T0 + 100, 14)
    assert [s["node"] for s in got] == ["d", "b", "c", "a"]
    b = got[1]
    assert b["jobs"] == ["1", "2"] and b["states"] == ["SLOW"] and b["last_ts"] == iso(T0 + 20)
    # a SLOW of a job holding an excluded node is explained by that node
    assert [s["node"] for s in nodes.suspects(evs, {"c"}, T0 + 100, 14)] == ["d", "a", "b"]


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


def test_suspects_event_without_ts():
    got = nodes.suspects([{"id": "x", "jobid": "1", "state": "SLOW", "node": "a"}], set(), T0, 14)
    assert [s["node"] for s in got] == ["a"]


def started(jobid, t, node, tags="rate=10"):
    return {**ev(jobid, "STARTED", t, node), "tags": tags}


def split(evs, now=T0 + 10_000, clears=()):
    got = nodes.analyze(evs, set(), now, 14, clears, 30)
    return [s["node"] for s in got["suspects"]], got["cleared"]


def test_rated_job_finished_without_slow_clears_suspect():
    evs = [ev("1", "SLOW", 10, "a,b"), started("2", 20, "a"), ev("2", "FINISHED", 90, "a")]
    sus, cleared = split(evs)
    assert sus == ["b"]
    assert cleared == [{"node": "a", "by": "auto", "why": "job 2 ended without a SLOW event",
                        "ts": iso(T0 + 90)}]


def test_finished_job_below_its_rate_does_not_clear():
    evs = [ev("1", "SLOW", 10, "a"), started("2", 20, "a"), {**ev("2", "FINISHED", 90, "a"), "steps_per_s": "9.8"}]
    assert split(evs)[0] == ["a"]
    evs[-1]["steps_per_s"] = "10.2"
    assert split(evs)[1][0]["why"] == "job 2 ran at 10.2 steps/s (rate=10)"


def test_running_rated_job_clears_after_warmup_plus_window():
    evs = [ev("1", "SLOW", 10, "a"), started("2", 20, "a")]
    assert split(evs, now=T0 + 20 + 30 * 60 + 1)[0] == []
    assert split(evs, now=T0 + 20 + 30 * 60 - 1)[0] == ["a"]


def test_unrated_or_slow_job_does_not_clear():
    unrated = [ev("1", "SLOW", 10, "a"), started("2", 20, "a", ""), ev("2", "FINISHED", 90, "a")]
    assert split(unrated)[0] == ["a"]
    slow = [ev("1", "SLOW", 10, "a"), started("2", 20, "a"), ev("2", "SLOW", 50, "a"),
            ev("2", "FINISHED", 90, "a")]
    assert split(slow)[0] == ["a"]
    earlier = [started("2", 5, "a"), ev("2", "FINISHED", 8, "a"), ev("1", "SLOW", 10, "a")]
    assert split(earlier)[0] == ["a"]


def clear_rec(node, upto, t):
    return {"id": f"c{node}{t}", "ts": iso(T0 + t), "kind": "node_clear", "node": node,
            "by": "me", "why": "swapped", "upto": upto}


def test_manual_clear_hides_node_until_new_evidence():
    evs = [ev("1", "SLOW", 10, "a,b")]
    clears = [clear_rec("a", "1:SLOW:10", 20)]
    sus, cleared = split(evs, clears=clears)
    assert sus == ["b"]
    assert cleared == [{"node": "a", "by": "me", "why": "swapped", "ts": iso(T0 + 20)}]
    evs.append(ev("3", "SLOW", 30, "a"))
    assert split(evs, clears=clears) == (["a", "b"], [])


def test_clear_cli_journals_per_node_and_rejects_non_suspect(cfg, journal, run, home):
    r = run("nodes", "clear", "a", "-m", "why")
    assert r.returncode == 2 and not list(home.glob("journal/*/*.ndjson"))
    journal.append("job_event", {"jobid": "1", "state": "SLOW", "node": "a,b"}, id="e1")
    r = run("nodes", "clear", "a", "-m", "swapped", "--by", "me")
    assert r.returncode == 0, r.stderr
    out = json.loads(run("nodes", "--json").stdout)
    assert [s["node"] for s in out["suspects"]] == ["b"]
    assert [(c["node"], c["by"], c["why"]) for c in out["cleared"]] == [("a", "me", "swapped")]
    assert run("nodes", "clear", "a", "-m", "again").returncode == 2
    assert run("nodes", "clear", "b").returncode == 2
