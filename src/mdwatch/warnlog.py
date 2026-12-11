import sys
from datetime import datetime
from pathlib import Path

from . import fsutil
from .config import Config


def warn_at(home: Path, text: str) -> None:
    log = home / "logs" / "warnings.log"
    try:
        if f" {text}" in log.read_text(errors="replace"):
            return
    except OSError:
        pass
    print(f"mdwatch: {text}", file=sys.stderr)
    stamp = datetime.fromtimestamp(fsutil.now()).strftime("%Y-%m-%dT%H:%M:%S")
    try:
        log.parent.mkdir(parents=True, exist_ok=True)
        with log.open("a") as f:
            f.write(f"{stamp} {text}\n")
    except OSError as e:
        print(f"mdwatch: cannot write {log}: {e}", file=sys.stderr)


def warn_once(cfg: Config, text: str) -> None:
    warn_at(cfg.home, text)
