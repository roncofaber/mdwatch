import json

from mdwatch.config import SETTINGS


def test_status_json_lists_every_setting_with_source(run):
    s = json.loads(run("status", "--json").stdout)
    assert set(s["settings"]) == set(SETTINGS) and s["settings"]["rate_drop"] == {"value": 25, "source": "default"}

