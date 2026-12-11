import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def run(tmp_path):
    def _run(*args):
        env = dict(os.environ)
        env["MDWATCH_HOME"] = str(tmp_path / "home")
        env["HOME"] = str(tmp_path / "userhome")
        return subprocess.run(
            [str(ROOT / "bin" / "mdwatch-py"), *args],
            check=False, env=env, capture_output=True, text=True,
        )

    return _run


@pytest.fixture
def home(tmp_path):
    return tmp_path / "home"


@pytest.fixture
def cfg(tmp_path, monkeypatch):
    from mdwatch.config import load_config

    monkeypatch.setenv("MDWATCH_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("MDWATCH_USER", "tester")
    monkeypatch.setenv("HOME", str(tmp_path / "userhome"))
    monkeypatch.delenv("MDWATCH_CONFIG", raising=False)
    monkeypatch.delenv("MDWATCH_HOOKS_DIR", raising=False)
    return load_config()


@pytest.fixture
def journal(cfg):
    from mdwatch.journal import Journal

    return Journal(cfg.home, "testhost")


@pytest.fixture
def fake_slurm(tmp_path, monkeypatch):
    bindir, fake = tmp_path / "bin", tmp_path / "fake"
    fake.mkdir()
    subprocess.run(
        ["bash", "-c", f"source {ROOT}/tests/fakebin.sh; make_fakebin {bindir}"], check=True,
    )
    (fake / "squeue.txt").write_text("")
    (fake / "sacct.txt").write_text("")
    monkeypatch.setenv("PATH", f"{bindir}:{os.environ['PATH']}")
    monkeypatch.setenv("FAKE_DIR", str(fake))
    monkeypatch.setenv("MDWATCH_LEASE_SETTLE", "0")
    monkeypatch.setenv("MDWATCH_INDEX", str(tmp_path / "idx" / "index.sqlite"))
    return fake
