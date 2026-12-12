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
