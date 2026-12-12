import json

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
