import subprocess
import sys
from pathlib import Path

import pytest

from mdwatch import __version__

SRC = Path(__file__).resolve().parents[2] / "src"


def test_version(run):
    assert run("version").stdout == f"mdwatch {__version__}\n"


def test_old_python_is_refused():
    r = subprocess.run(
        [sys.executable, "-c",
         "import mdwatch.__main__ as m; m.check_python((3, 11))"],
        check=False, env={"PYTHONPATH": str(SRC)},
        capture_output=True, text=True,
    )
    assert "needs Python 3.12" in r.stderr
    assert r.returncode == 2


def test_subcommand_help_prints_usage(run):
    assert run("events", "--help").stdout.startswith("mdwatch - SLURM job event watcher")


def test_unknown_command(run):
    r = run("bogus")
    assert r.returncode == 1
    assert r.stderr.startswith("unknown command: bogus\n")


def _system_python_is_old():
    p = Path("/usr/bin/python3")
    if not p.exists():
        return False
    r = subprocess.run(
        [str(p), "-c", "import sys; print(sys.version_info < (3, 12))"],
        capture_output=True, text=True, check=False,
    )
    return r.stdout.strip() == "True"


@pytest.mark.skipif(not _system_python_is_old(), reason="no /usr/bin/python3 below 3.12")
def test_bare_old_python_is_refused_not_traceback():
    r = subprocess.run(
        ["/usr/bin/python3", "-s", "-m", "mdwatch", "version"],
        check=False, env={"PYTHONPATH": str(SRC)}, capture_output=True, text=True,
    )
    assert r.returncode == 2
    assert "needs Python 3.12" in r.stderr


def test_shim_skips_a_python_older_than_3_12(run, tmp_path, monkeypatch):
    old = tmp_path / "old-python"
    old.write_text("#!/bin/sh\nexit 1\n")
    old.chmod(0o755)
    monkeypatch.setenv("MDWATCH_PYTHON", str(old))
    assert run("version").stdout == f"mdwatch {__version__}\n"


def test_config_set_writes_above_tables(run, home):
    home.mkdir(parents=True)
    (home / "config.toml").write_text('ntfy_topic = "t"\n\n[hook_env]\nA = "b"\n')
    assert run("config", "set", "target_margin", "10").returncode == 0
    assert run("config", "set", "target_margin", "12").returncode == 0
    assert (home / "config.toml").read_text() == 'ntfy_topic = "t"\ntarget_margin = 12\n\n[hook_env]\nA = "b"\n'
    assert run("config", "set", "target_margin", "x").returncode == 2
    assert run("config", "set", "nosuch", "1").returncode == 2
    assert "target_margin = 12" in (home / "config.toml").read_text()


def test_watch_with_broken_config_warns_and_pushes_once(run, home, fake_slurm):
    home.mkdir(parents=True)
    (home / "config.toml").write_text('ntfy_topic = "t"\n[hook_env]\ntarget_margin = 10\n')
    for _ in range(2):
        r = run("watch")
        assert r.returncode == 2 and "move it above [hook_env]" in r.stderr
    assert (home / "logs" / "warnings.log").read_text().count("config error") == 1
    pushes = (fake_slurm / "curl.log").read_text()
    assert pushes.count("Priority: 5") == 1
