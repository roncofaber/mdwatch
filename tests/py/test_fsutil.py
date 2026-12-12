import os
import time

from mdwatch import fsutil
from mdwatch.checks import run_check


def hanging(tmp_path):
    p = tmp_path / "hang.sh"
    p.write_text("#!/bin/sh\nsleep 100 &\nwait\n")
    os.chmod(p, 0o755)
    return str(p)


def test_run_bounded_kills_the_process_group(tmp_path):
    t = time.monotonic()
    code, _, _ = fsutil.run_bounded([hanging(tmp_path)], 1)
    assert code is None and time.monotonic() - t < 3


def test_run_bounded_returns_output():
    assert fsutil.run_bounded(["sh", "-c", "cat; echo e >&2; exit 3"], 5, input="hi") == (3, "hi", "e\n")


def test_hung_slow_check_returns_on_time(tmp_path):
    t = time.monotonic()
    assert run_check(hanging(tmp_path), "1", timeout=1) is None
    assert time.monotonic() - t < 3
