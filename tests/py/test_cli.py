import subprocess
import sys
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "src"


def test_version(run):
    assert run("version").stdout == "mdwatch 1.0.0.dev0\n"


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
