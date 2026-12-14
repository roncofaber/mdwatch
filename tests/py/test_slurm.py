import os
import stat

import pytest

from mdwatch.config import load_config
from mdwatch.slurm import (
    TERMINAL_EVENTS,
    canonical_state,
    expand_nodes,
    own_jobs_ahead,
    pend_warn_seconds,
    sacct_finished,
    sacct_max_rss,
    sacct_recent,
    scancel,
    squeue_rows,
    to_seconds,
)
from mdwatch.tags import parse_tags, tag_set, tag_value, tags_str


@pytest.mark.parametrize("s,n", [("1-02:03:04", 93784), ("03:04", 184), ("5", 300), ("12:00.500", 720), ("UNLIMITED", 0)])
def test_to_seconds(s, n):
    assert to_seconds(s) == n


def test_tags():
    tags = parse_tags("x mdwatch:stall=30,notify=high y")
    assert tags == ["stall=30", "notify=high"]
    assert tag_value(tags, "stall") == "30" and tag_value(tags, "no") == ""
    assert tag_set(["off"], "off") and not tag_set(tags, "off")
    assert tags_str(tags) == "stall=30 notify=high"
    assert parse_tags("no tags") == []


def test_pend_warn_clamp():
    assert pend_warn_seconds("25%:1h:12h", "3-00:00:00") == 12 * 3600
    assert pend_warn_seconds("25%", "04:00:00") == 3600
    assert pend_warn_seconds("90m", "") == 5400
    assert pend_warn_seconds("bogus", "") is None


def test_states():
    assert canonical_state("CANCELLED by 5") == "CANCELLED" and canonical_state("COMPLETED") == "FINISHED"
    assert "OUT_OF_TIME" in TERMINAL_EVENTS


@pytest.fixture
def fake(tmp_path, monkeypatch):
    bindir = tmp_path / "bin"
    bindir.mkdir()
    log = tmp_path / "calls.log"

    def make(name, body):
        p = bindir / name
        p.write_text(f'#!/usr/bin/env bash\nprintf \'%s\\n\' "{name} $*" >> "{log}"\n{body}\n')
        p.chmod(p.stat().st_mode | stat.S_IEXEC)

    monkeypatch.setenv("PATH", f"{bindir}:{os.environ['PATH']}")
    monkeypatch.setenv("MDWATCH_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("MDWATCH_USER", "me")
    monkeypatch.setenv("MDWATCH_CLUSTERS", "lrc")
    cfg = load_config(dict(os.environ))
    return make, cfg, log


def test_squeue_rows_keep_comment_pipes_and_cluster_flag(fake):
    make, cfg, log = fake
    make("squeue", "echo '12|RUNNING|n|n1|1:00|2:00|/w|None|t|mdwatch:a|b|etna'")
    (row,) = squeue_rows(cfg)
    assert row.comment == "mdwatch:a|b" and row.workdir == "/w" and row.partition == "etna"
    assert log.read_text().strip() == "squeue -M lrc -u me -h -o %i|%T|%j|%N|%M|%l|%Z|%r|%V|%k|%P"


def test_sacct_and_failures(fake):
    make, cfg, _ = fake
    make("sacct", 'case "$*" in *MaxRSS*) printf "12|\\n12.batch|2G\\n12.0|1MB\\n";; '
                  '*Comment*) echo "12|COMPLETED|n|1|n1|0:0|/w|o|e|2|3|4|5G|c|d";; esac')
    assert sacct_max_rss(cfg, ["12"]) == {"12": 2147483648}
    (row,) = sacct_finished(cfg, ["12"])
    assert row.comment == "c|d" and row.reqmem == "5G"
    make("sacct", "exit 1")
    assert sacct_recent(cfg, "2026-01-01T00:00:00") is None
    assert sacct_finished(cfg, ["12"]) == []


def test_own_jobs_ahead_ignores_clusters_and_held(fake):
    make, cfg, log = fake
    make("squeue", "printf '1|p|10|Resources\\n2|p|20|Priority\\n3|p|30|Dependency\\n4|q|40|Priority\\n'")
    assert own_jobs_ahead(cfg, "1") == ["2"]
    assert "-M" not in log.read_text()


def test_expand_nodes_and_scancel(fake):
    make, cfg, log = fake
    make("scontrol", "exit 1")
    assert expand_nodes("b,a,b") == ["a", "b"]
    make("scancel", "exit 0")
    assert scancel(cfg, ["1", "2"]) is True
    assert log.read_text().splitlines()[-1] == "scancel -M lrc 1 2"
