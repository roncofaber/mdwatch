import json
import os
import sys
import uuid
from pathlib import Path

from . import fsutil

RESERVED = {"id", "ts", "kind", "host", "collector_epoch"}
_reported: set[tuple[str, int]] = set()


def job_event_id(cluster: str, jobid: str, state: str, n: int) -> str:
    return f"{cluster}:{jobid}:{state}:{n}"


class Journal:
    def __init__(self, home: Path, host: str):
        self.home = home
        self.host = host
        self.path: Path | None = None

    def _open_path(self) -> Path:
        start = fsutil.now()
        month = fsutil.iso(start)[:7]
        return (self.home / "journal" / month
                / f"{self.host}-{os.getpid()}-{start}.ndjson")

    def append(self, kind: str, body: dict, id: str | None = None,
               epoch: int | None = None, ts: str | None = None) -> dict:
        clash = RESERVED & body.keys()
        if clash:
            raise ValueError(f"reserved journal keys in body: {sorted(clash)}")
        record = {
            "id": id or uuid.uuid4().hex,
            "ts": ts or fsutil.iso(fsutil.now()),
            "kind": kind,
            "host": self.host,
            "collector_epoch": epoch,
            **body,
        }
        if self.path is None:
            self.path = self._open_path()
            self.path.parent.mkdir(parents=True, exist_ok=True)
        line = (json.dumps(record, separators=(",", ":")) + "\n").encode()
        fd = os.open(self.path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
        try:
            view = memoryview(line)
            while view:
                view = view[os.write(fd, view):]
            os.fsync(fd)
        finally:
            os.close(fd)
        return record


def journal_files(home: Path) -> list[Path]:
    return sorted((home / "journal").glob("*/*.ndjson"))


def read_from(path: Path, offset: int) -> tuple[list[dict], int]:
    with open(path, "rb") as f:
        f.seek(offset)
        data = f.read()
    end = data.rfind(b"\n") + 1
    records = []
    pos = offset
    for raw in data[:end].split(b"\n")[:-1]:
        try:
            rec = json.loads(raw)
            if not isinstance(rec, dict):
                raise TypeError("not an object")
            records.append(rec)
        except (ValueError, TypeError):
            key = (str(path), pos)
            if key not in _reported:
                _reported.add(key)
                print(f"mdwatch: skipping bad journal line at {path}:{pos}",
                      file=sys.stderr)
        pos += len(raw) + 1
    return records, offset + end
