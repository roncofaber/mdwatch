import json
import os

from mdwatch import campaigns, jobs


def ev(jobid, state, ts="2026-01-01T00:00:00Z", **kw):
    return {"jobid": jobid, "state": state, "ts": ts, **kw}


def test_summarize_phases():
    events = [
        ev("1", "SUBMITTED"),
        ev("2", "SUBMITTED"), ev("2", "STARTED"),
        ev("3", "STARTED"), ev("3", "SLOW"),
        ev("4", "STARTED"), ev("4", "FAILED"),
        ev("5", "STARTED"), ev("5", "REQUEUED"),
    ]
    s = jobs.summarize(events)
    assert {k: v.phase for k, v in s.items()} == {
        "1": "PENDING", "2": "RUNNING", "3": "RUNNING", "4": "FAILED", "5": "PENDING"}
    assert s["3"].last_state == "SLOW"


def test_member_by_dir_and_tag():
    c = campaigns.Campaign("X", ["/s/camp"], "")
    other = campaigns.Campaign("Y", ["/s/other"], "")

    def job(workdir=None, tags=()):
        e = ev("1", "STARTED", tags=" ".join(tags))
        if workdir is not None:
            e["workdir"] = workdir
        return jobs.summarize([e])["1"]

    assert campaigns.member(c, job("/s/camp"))
    assert campaigns.member(c, job("/s/camp/a/b"))
    assert not campaigns.member(c, job("/s/campaign2"))
    assert campaigns.member(c, job(None, ["campaign=X"]))
    assert not campaigns.member(other, job(None, ["campaign=X"]))
    assert not campaigns.member(c, job(None))


def test_add_resolves_dirs(home, tmp_path, monkeypatch):
    (tmp_path / "rel" / "dir").mkdir(parents=True)
    (tmp_path / "link").symlink_to(tmp_path / "rel")
    monkeypatch.chdir(tmp_path)
    c = campaigns.add(home, "c1", ["rel/dir/", "link/dir"], "")
    real = str((tmp_path / "rel" / "dir").resolve())
    assert c.dirs == [real]
    assert [x.dirs for x in campaigns.load_all(home)] == [[real]]
    campaigns.add(home, "c1", ["/x/y"], "new")
    assert [(x.dirs, x.description) for x in campaigns.load_all(home)] == [(["/x/y"], "new")]
    assert campaigns.remove(home, "c1") and not (home / "campaigns" / "c1").exists()
    assert not campaigns.remove(home, "c1")


def test_campaign_cli_json(run, tmp_path):
    assert run("campaign", "add", "c1", str(tmp_path), "-m", "demo").returncode == 0
    out = json.loads(run("campaign", "list", "--json").stdout)
    assert out[0]["name"] == "c1" and out[0]["description"] == "demo"
    assert json.loads(run("campaign", "show", "c1", "--json").stdout)["counts"] == {}
    assert run("campaign", "show", "nope").returncode == 2
    assert run("campaign", "add", "bad/name", str(tmp_path)).returncode == 2
    assert run("campaign", "remove", "nope").returncode == 2
    assert run("campaign", "remove", "c1").returncode == 0


def test_summary_rate():
    events = [
        ev("1", "STARTED", workdir="/s/c", tags="stall=90 rate=100"),
        ev("1", "SLOW", rate=6.4),
    ]
    c = campaigns.Campaign("c", ["/s/c"], "")
    s = campaigns.summary(c, jobs.summarize(events))
    assert s["counts"] == {"RUNNING": 1}
    assert s["jobs"][0]["expected_rate"] == 100.0 and s["jobs"][0]["rate"] == 6.4


def test_index_records(cfg, journal):
    from mdwatch.index import open_index

    journal.append("job_event", {"jobid": "1", "state": "STARTED"})
    journal.append("ack", {"item": "x"})
    recs = open_index(cfg).records("job_event")
    assert len(recs) == 1 and "id" in recs[0] and "ts" in recs[0]
    assert os.path.isdir(cfg.home)


def test_remove_rejects_paths_outside_campaigns(home, run, tmp_path):
    campaigns.add(home, "c1", ["/x"], "")
    victim = home / "x"
    victim.mkdir()
    (victim / "keep").write_text("1")
    assert not campaigns.remove(home, "../x")
    assert (victim / "keep").exists()
    assert run("campaign", "remove", "../x").returncode == 2


def test_toml_round_trip_non_ascii(home, capsys):
    desc = 'café \U0001F9EA "q" \\ \x7f\ttab'
    campaigns.add(home, "u", ["/s/ü\U0001F9EA"], desc)
    [c] = campaigns.load_all(home)
    assert c.description == desc and c.dirs == ["/s/ü\U0001F9EA"]
    (home / "campaigns" / "u" / "campaign.toml").write_text("dirs = [")
    assert campaigns.load_all(home) == []
    assert "skipping unreadable campaign file" in capsys.readouterr().err
