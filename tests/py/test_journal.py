import json
import os

import pytest

from mdwatch.fsutil import atomic_write, iso, now
from mdwatch.journal import Journal, job_event_id, journal_files, read_from


def write(home, text):
    p = home / "journal" / "2026-12" / "x-1-1.ndjson"
    p.parent.mkdir(parents=True)
    p.write_text(text)
    return p


def append_raw(p, text):
    with open(p, "a") as f:
        f.write(text)


def test_two_writers_two_files(home):
    Journal(home, "a").append("x", {})
    Journal(home, "b").append("x", {})
    files = journal_files(home)
    assert len(files) == 2
    for f in files:
        assert len(read_from(f, 0)[0]) == 1


def test_append_fields(home, monkeypatch):
    monkeypatch.setenv("MDWATCH_NOW", "1796990000")
    j = Journal(home, "h")
    rec = j.append("k", {"a": 1}, id="i", epoch=7)
    assert rec == {"id": "i", "ts": iso(1796990000), "kind": "k", "host": "h",
                   "collector_epoch": 7, "a": 1}
    assert j.path.name == f"h-{os.getpid()}-1796990000.ndjson"
    assert j.path.parent.name == "2026-12"
    assert json.loads(j.path.read_text()) == rec
    assert Journal(home, "h").append("k", {})["collector_epoch"] is None


def test_reserved_key_rejected(home):
    with pytest.raises(ValueError):
        Journal(home, "h").append("k", {"host": "z"})


def test_partial_line_waits(home):
    p = write(home, '{"id": "1", "kind": "x"}\n{"id": "2", "ki')
    recs, off = read_from(p, 0)
    assert [r["id"] for r in recs] == ["1"]
    append_raw(p, 'nd": "x"}\n')
    recs, _ = read_from(p, off)
    assert [r["id"] for r in recs] == ["2"]


def test_bad_line_skipped_and_logged_once(home, capsys):
    p = write(home, 'not json\n{"id": "1"}\n')
    assert [r["id"] for r in read_from(p, 0)[0]] == ["1"]
    read_from(p, 0)
    assert capsys.readouterr().err.count("skipping bad journal line") == 1


def test_non_object_lines_skipped(home):
    p = write(home, '5\n[]\n"x"\n{"id": "1"}\n')
    recs, off = read_from(p, 0)
    assert [r["id"] for r in recs] == ["1"]
    assert off == p.stat().st_size


def test_atomic_write(home):
    p = home / "sub" / "f"
    atomic_write(p, "hi", 0o600)
    assert p.read_text() == "hi"
    assert p.stat().st_mode & 0o777 == 0o600
    assert [x.name for x in p.parent.iterdir()] == ["f"]


def test_event_id():
    assert job_event_id("lr", "12", "SLOW", 2) == "lr:12:SLOW:2"


def test_now_override(monkeypatch):
    monkeypatch.setenv("MDWATCH_NOW", "100")
    assert now() == 100
