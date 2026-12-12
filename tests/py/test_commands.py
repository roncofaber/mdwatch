import json
import os

from mdwatch.cli import main
from mdwatch.config import SETTINGS


def test_status_json_lists_every_setting_with_source(run):
    s = json.loads(run("status", "--json").stdout)
    assert set(s["settings"]) == set(SETTINGS) and s["settings"]["rate_drop"] == {"value": 25, "source": "default"}



def test_wait_ignores_repeated_job_ids(cfg, fake_slurm, capsys):
    events = cfg.home / "events"
    events.mkdir(parents=True)
    (events / "2026-01-01T000000Z_77_FINISHED.json").write_text("{}")
    assert main(["wait", "77", "77", "--timeout", "5"]) == 0
    assert capsys.readouterr().out == "77 FINISHED\n"


def test_tail_reads_from_the_end_and_bounds_odd_files(tmp_path):
    from mdwatch.commands import BLOCK, _tail

    big = tmp_path / "big"
    big.write_text("".join(f"line {i}\n" for i in range(50000)))
    assert _tail(str(big), 3) == "line 49997\nline 49998\nline 49999\n"
    flat = tmp_path / "flat"
    flat.write_text("x" * (3 * BLOCK))
    assert _tail(str(flat), 5) == "x" * BLOCK
    assert _tail(str(tmp_path), 5) == "" and _tail(str(tmp_path / "none"), 5) is None


def test_wait_on_reports_a_standing_event_and_keeps_exit_rules(cfg, fake_slurm, capsys, monkeypatch):
    monkeypatch.setenv("MDWATCH_WAIT_INTERVAL", "1")
    events = cfg.home / "events"
    events.mkdir(parents=True)
    (events / "2026-01-01T000000Z_88_PENDING_TOO_LONG.json").write_text("{}")
    (events / "2026-01-01T000000Z_89_PENDING_TOO_LONG.json").write_text("{}")
    (events / "2026-01-02T000000Z_89_STARTED.json").write_text("{}")
    (events / "2026-01-03T000000Z_88_FINISHED.json").write_text("{}")
    (events / "2026-01-03T000000Z_89_FINISHED.json").write_text("{}")
    for f in events.iterdir():
        os.utime(f, (1, 1))
    assert main(["wait", "88", "--on", "PENDING_TOO_LONG", "--timeout", "5"]) == 0
    assert "already raised" not in capsys.readouterr().err
    (events / "2026-01-03T000000Z_88_FINISHED.json").unlink()
    (fake_slurm / "squeue.txt").write_text("")
    assert main(["wait", "88", "--on", "PENDING_TOO_LONG", "--timeout", "1"]) == 124
    err = capsys.readouterr().err
    assert "mdwatch wait: 88 PENDING_TOO_LONG already raised at 2026-01-01T000000Z (event: " in err
    assert "not counted, use --since to replay" in err


def test_tail_splits_on_newlines_only(tmp_path):
    from mdwatch.commands import _tail

    log = tmp_path / "bar"
    log.write_bytes(b"a\nb\rc\rd\ne\n")
    assert _tail(str(log), 2) == "b\rc\rd\ne\n"


def test_status_masks_url_password_with_slash_and_at():
    from mdwatch.commands import _mask_url

    assert _mask_url("https://user:p/a@ss@ntfy.example:8080/x") == "https://***@ntfy.example:8080/x"
    assert _mask_url("https://ntfy.sh") == "https://ntfy.sh"


def test_events_n_returns_the_last_n_in_order(cfg, journal, capsys):
    from mdwatch.emit import Emitter

    em = Emitter(cfg, journal, 1)
    for jid in ("1", "2", "3"):
        em.emit(jid, "sim", "STARTED", 1, {})
    capsys.readouterr()
    assert main(["events", "2", "--json"]) == 0
    assert [e["jobid"] for e in json.loads(capsys.readouterr().out)] == ["2", "3"]
    assert main(["events", "0", "--json"]) == 0
    assert capsys.readouterr().out == "[]\n"


def test_cancel_prints_scancel_stderr(cfg, tmp_path, monkeypatch, capsys):
    bindir = tmp_path / "bin2"
    bindir.mkdir()
    (bindir / "scancel").write_text("#!/bin/sh\necho 'scancel: error: Invalid job id 9' >&2\nexit 1\n")
    (bindir / "scancel").chmod(0o755)
    monkeypatch.setenv("PATH", f"{bindir}:{os.environ['PATH']}")
    assert main(["cancel", "9", "-m", "x"]) == 1
    assert "Invalid job id 9" in capsys.readouterr().err
