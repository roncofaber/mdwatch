import json
import os
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path

from mdwatch import fsutil


@dataclass
class Lease:
    host: str
    pid: int
    epoch: int
    expires: int


def _path(home: Path) -> Path:
    return home / "lease"


def read_lease(home: Path) -> Lease | None:
    path = _path(home)
    try:
        data = json.loads(path.read_text())
        return Lease(str(data["host"]), int(data["pid"]), int(data["epoch"]), int(data["expires"]))
    except FileNotFoundError:
        return None
    except (OSError, ValueError, OverflowError, KeyError, TypeError, AttributeError):
        print(f"mdwatch: unreadable lease file {path}", file=sys.stderr)
        return None


def _write(home: Path, lease: Lease) -> None:
    fsutil.atomic_write(_path(home), json.dumps(asdict(lease)) + "\n")


def release(home: Path, host: str) -> None:
    current = read_lease(home)
    if current is not None and current.host == host and current.expires > 0:
        _write(home, Lease(host, current.pid, current.epoch, 0))


def acquire(home: Path, host: str, now: int, ttl: int, settle: float) -> Lease | None:
    current = read_lease(home)
    if current is not None and current.host == host:
        renewed = Lease(host, os.getpid(), current.epoch, now + ttl)
        _write(home, renewed)
        return renewed
    if current is not None and now < current.expires:
        return None
    claim = Lease(host, os.getpid(), (current.epoch if current else 0) + 1, now + ttl)
    _write(home, claim)
    time.sleep(settle)
    final = read_lease(home)
    return final if final is not None and final.host == host else None
