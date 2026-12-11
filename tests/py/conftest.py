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
