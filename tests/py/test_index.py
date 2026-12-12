import os
import sqlite3

import pytest

from mdwatch import index as index_mod
from mdwatch.config import Config
from mdwatch.index import Index, open_index
from mdwatch.journal import Journal


@pytest.fixture
def cfg(tmp_path, home):
    return Config(home, tmp_path / "hooks", [], tmp_path / "idx" / "index.sqlite", {}, {}, {})


@pytest.fixture(autouse=True)
def _reset_warning():
    index_mod._warned = False


def ev(j, jobid, state, id=None):
    return j.append("job_event", {"jobid": jobid, "state": state, "name": "n"}, id=id)


def dump(idx):
    return idx.db.execute("select id, ts, kind, jobid, state, body from records order by id").fetchall()


def test_incremental_equals_rebuild(home, cfg):
    j = Journal(home, "a")
    idx = open_index(cfg)
    ev(j, "1", "STARTED")
    assert idx.refresh(home) == 1
    ev(j, "1", "FINISHED")
    ev(j, "2", "STARTED")
    assert idx.refresh(home) == 2
    assert idx.refresh(home) == 0
    fresh = Index(sqlite3.connect(":memory:"))
    fresh.rebuild(home)
    assert dump(idx) == dump(fresh)
    assert idx.latest_states() == {"1": "FINISHED", "2": "STARTED"}
    assert idx.latest_event("1")["state"] == "FINISHED"
    assert "id" not in idx.latest_event("1")
    assert [e["state"] for e in idx.events(jobid="1")] == ["STARTED", "FINISHED"]
    assert len(idx.events(limit=1)) == 1


def test_duplicate_ids_dropped(home, cfg):
    ev(Journal(home, "a"), "1", "STARTED", id="same")
    ev(Journal(home, "b"), "1", "STARTED", id="same")
    idx = open_index(cfg)
    assert len(idx.events()) == 1


def test_partial_line_picked_up_later(home, cfg):
    j = Journal(home, "a")
    ev(j, "1", "STARTED")
    idx = open_index(cfg)
    with open(j.path, "ab") as f:
        f.write(b'{"id":"p","ts":"2026-12-11T00:00:00Z","kind":"job_event","jobid":"9"')
    assert idx.refresh(home) == 0
    with open(j.path, "ab") as f:
        f.write(b',"state":"FAILED"}\n')
    assert idx.refresh(home) == 1
    assert idx.latest_states()["9"] == "FAILED"


def test_truncated_file_reread(home, cfg):
    j = Journal(home, "a")
    ev(j, "1", "STARTED", id="x1")
    ev(j, "1", "FINISHED", id="x2")
    idx = open_index(cfg)
    j.path.write_text(j.path.read_text().splitlines()[0] + "\n")
    assert idx.refresh(home) == 0
    assert len(idx.events()) == 2


def test_cancel_reason(home, cfg):
    j = Journal(home, "a")
    j.append("cancel", {"jobid": "1", "why": "old", "ok": True})
    j.append("cancel", {"jobid": "1", "why": "failed", "ok": False})
    j.append("cancel", {"jobid": "1", "why": "new", "ok": True})
    idx = open_index(cfg)
    assert idx.cancel_reason("1") == "new"
    assert idx.cancel_reason("2") == ""


def test_corrupt_file_rebuilt(home, cfg):
    ev(Journal(home, "a"), "1", "STARTED")
    cfg.index_path.parent.mkdir(mode=0o700)
    cfg.index_path.write_bytes(b"garbage" * 1000)
    assert len(open_index(cfg).events()) == 1


def test_schema_change_rebuilds(home, cfg):
    ev(Journal(home, "a"), "1", "STARTED")
    idx = open_index(cfg)
    idx.db.execute("update meta set value='0' where key='schema'")
    idx.db.commit()
    idx.db.close()
    again = open_index(cfg)
    assert len(again.events()) == 1
    assert again.db.execute("select value from meta where key='schema'").fetchone()[0] == "1"


def test_unusable_dir_falls_back_to_memory(home, cfg, tmp_path, capsys):
    blocker = tmp_path / "blocker"
    blocker.write_text("")
    bad = Config(home, cfg.hooks_dir, [], blocker / "sub" / "index.sqlite", {}, {}, {})
    ev(Journal(home, "a"), "1", "STARTED")
    assert len(open_index(bad).events()) == 1
    open_index(bad)
    assert capsys.readouterr().err.count("mdwatch: index") == 1


def test_foreign_owner_dir_refused(home, cfg, monkeypatch, capsys):
    ev(Journal(home, "a"), "1", "STARTED")
    open_index(cfg).db.close()
    monkeypatch.setattr(os, "getuid", lambda: os.stat(cfg.index_path.parent).st_uid + 1)
    idx = open_index(cfg)
    assert len(idx.events()) == 1
    assert "mdwatch: index" in capsys.readouterr().err


def test_locked_db_not_deleted(home, cfg, monkeypatch, capsys):
    ev(Journal(home, "a"), "1", "STARTED")
    open_index(cfg).db.close()
    monkeypatch.setattr(index_mod, "BUSY_MS", 50)
    other = sqlite3.connect(cfg.index_path, isolation_level=None)
    other.execute("begin exclusive")
    idx = open_index(cfg)
    other.close()
    assert cfg.index_path.exists()
    assert len(idx.events()) == 1
    assert "mdwatch: index" in capsys.readouterr().err
    assert len(open_index(cfg).events()) == 1


def test_corrupt_during_refresh_rebuilt(home, cfg, monkeypatch):
    ev(Journal(home, "a"), "1", "STARTED")
    real = Index.refresh
    calls = []

    def flaky(self, h):
        calls.append(1)
        if len(calls) == 1:
            raise sqlite3.DatabaseError("database disk image is malformed")
        return real(self, h)

    monkeypatch.setattr(Index, "refresh", flaky)
    monkeypatch.setattr(index_mod, "_corrupt", lambda e: "malformed" in str(e))
    assert len(open_index(cfg).events()) == 1
    assert len(calls) == 2


def test_open_dir_and_symlink_dir_fall_back(home, cfg, tmp_path, capsys):
    ev(Journal(home, "a"), "1", "STARTED")
    d = cfg.index_path.parent
    d.mkdir()
    d.chmod(0o755)
    assert len(open_index(cfg).events()) == 1
    assert not cfg.index_path.exists()
    real = tmp_path / "real"
    real.mkdir(mode=0o700)
    link = Config(home, cfg.hooks_dir, [], tmp_path / "link" / "index.sqlite", {}, {}, {})
    (tmp_path / "link").symlink_to(real)
    index_mod._warned = False
    assert len(open_index(link).events()) == 1
    assert not (real / "index.sqlite").exists()
