import contextlib
import os
import signal
import time

from mdwatch import fsutil
from mdwatch.checks import check_output, run_check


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
    assert check_output(hanging(tmp_path), "1", timeout=1) == (None, "timed out after 1s")
    assert check_output("sh -c 'echo no step >&2; exit 1'", "1", timeout=5) == (None, "exit 1: no step")


def test_escaped_descendant_holding_the_pipe_does_not_stall(tmp_path):
    p = tmp_path / "escape.sh"
    pids = tmp_path / "pids"
    p.write_text(f"#!/bin/sh\nsetsid sleep 100 &\necho $! >> {pids}\necho hi\nsleep 100\n")
    os.chmod(p, 0o755)
    try:
        t = time.monotonic()
        assert run_check(str(p), "1", timeout=1) is None
        assert time.monotonic() - t < 3.5
        t = time.monotonic()
        assert fsutil.run_bounded([str(p)], 1) == (None, "hi\n", "")
        assert time.monotonic() - t < 3.5
    finally:
        for pid in pids.read_text().split():
            with contextlib.suppress(ProcessLookupError):
                os.kill(int(pid), signal.SIGKILL)
