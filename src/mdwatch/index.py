import json
import os
import sqlite3
import stat
import sys
from pathlib import Path

from .config import Config
from .journal import RESERVED, journal_files, read_from

SCHEMA_VERSION = 1
BUSY_MS = 5000
_warned = False


class SchemaMismatch(sqlite3.DatabaseError):
    pass

_SCHEMA = """
create table if not exists meta(key text primary key, value text);
create table if not exists files(path text primary key, offset integer not null);
create table if not exists records(
    id text primary key, ts text, kind text, jobid text, state text, body text);
create index if not exists records_kind_job_ts on records(kind, jobid, ts);
"""


def _strip(body: str) -> dict:
    return {k: v for k, v in json.loads(body).items() if k not in RESERVED}


class Index:
    def __init__(self, db: sqlite3.Connection):
        self.db = db
        self.db.execute(f"pragma busy_timeout={BUSY_MS}")
        self.db.executescript(_SCHEMA)
        row = self.db.execute("select value from meta where key='schema'").fetchone()
        if row is None:
            self.db.execute("insert into meta values('schema', ?)", (str(SCHEMA_VERSION),))
            self.db.commit()
        elif row[0] != str(SCHEMA_VERSION):
            raise SchemaMismatch("schema version mismatch")

    def refresh(self, home: Path) -> int:
        added = 0
        self.db.execute("begin immediate")
        try:
            for path in journal_files(home):
                row = self.db.execute("select offset from files where path=?", (str(path),)).fetchone()
                stored = row[0] if row else None
                offset = stored or 0
                try:
                    if path.stat().st_size < offset:
                        offset = 0
                    records, new_offset = read_from(path, offset)
                except FileNotFoundError:
                    continue
                for rec in records:
                    cur = self.db.execute(
                        "insert or ignore into records(id, ts, kind, jobid, state, body)"
                        " values(?,?,?,?,?,?)",
                        (rec.get("id"), rec.get("ts"), rec.get("kind"), _text(rec.get("jobid")),
                         _text(rec.get("state")), json.dumps(rec, separators=(",", ":"))),
                    )
                    added += cur.rowcount
                if new_offset != stored:
                    self.db.execute("insert or replace into files values(?,?)", (str(path), new_offset))
        except BaseException:
            self.db.rollback()
            raise
        self.db.commit()
        return added

    def rebuild(self, home: Path) -> None:
        with self.db:
            self.db.execute("delete from records")
            self.db.execute("delete from files")
        self.refresh(home)

    def events(self, limit: int | None = None, jobid: str | None = None) -> list[dict]:
        sql = "select body from records where kind='job_event'"
        args: list = []
        if jobid is not None:
            sql += " and jobid=?"
            args.append(jobid)
        sql += " order by ts, rowid"
        if limit is not None:
            sql += " limit ?"
            args.append(limit)
        return [_strip(b) for (b,) in self.db.execute(sql, args)]

    def records(self, kind: str, since: str | None = None, jobid: str | None = None) -> list[dict]:
        sql = "select body from records where kind=?"
        args: list = [kind]
        if jobid is not None:
            sql += " and jobid=?"
            args.append(jobid)
        if since is not None:
            sql += " and ts>=?"
            args.append(since)
        sql += " order by ts, rowid"
        return [json.loads(b) for (b,) in self.db.execute(sql, args)]

    def last_events(self, n: int) -> list[dict]:
        rows = self.db.execute(
            "select body from records where kind='job_event' order by ts desc, rowid desc limit ?", (n,))
        return [_strip(b) for (b,) in reversed(rows.fetchall())]

    def latest_event(self, jobid: str) -> dict | None:
        row = self.db.execute(
            "select body from records where kind='job_event' and jobid=?"
            " order by ts desc, rowid desc limit 1", (jobid,)).fetchone()
        return _strip(row[0]) if row else None

    def latest_states(self) -> dict[str, str]:
        rows = self.db.execute(
            "select jobid, state from records where kind='job_event' and jobid is not null"
            " order by ts, rowid")
        return dict(rows)

    def cancel_reason(self, jobid: str) -> str:
        for (body,) in self.db.execute(
                "select body from records where kind='cancel' and jobid=?"
                " order by ts desc, rowid desc", (jobid,)):
            rec = json.loads(body)
            if rec.get("ok") is True:
                return str(rec.get("why", ""))
        return ""


def _text(v: object) -> str | None:
    return None if v is None else str(v)


def _warn(reason: str) -> None:
    global _warned
    if not _warned:
        _warned = True
        print(f"mdwatch: index on local disk unusable ({reason}); using memory", file=sys.stderr)


def _dir_ok(d: Path) -> bool:
    d.mkdir(mode=0o700, parents=True, exist_ok=True)
    st = os.lstat(d)
    return stat.S_ISDIR(st.st_mode) and st.st_uid == os.getuid() and not st.st_mode & 0o077


def _connect(path: Path) -> Index:
    db = sqlite3.connect(path, timeout=BUSY_MS / 1000)
    try:
        db.execute("pragma journal_mode=wal")
        return Index(db)
    except BaseException:
        db.close()
        raise


def _corrupt(e: sqlite3.Error) -> bool:
    if isinstance(e, SchemaMismatch):
        return True
    return getattr(e, "sqlite_errorname", "") in ("SQLITE_CORRUPT", "SQLITE_NOTADB")


def _open_file(path: Path, home: Path) -> Index:
    deleted = retried = False
    while True:
        idx = None
        try:
            idx = _connect(path)
            idx.refresh(home)
            return idx
        except sqlite3.Error as e:
            if idx is not None:
                idx.db.close()
            if _corrupt(e) and not deleted:
                deleted = True
                for suffix in ("", "-wal", "-shm"):
                    Path(str(path) + suffix).unlink(missing_ok=True)
            elif isinstance(e, sqlite3.OperationalError) and not _corrupt(e) and not retried:
                retried = True
            else:
                raise


def open_index(cfg: Config) -> Index:
    try:
        if not _dir_ok(cfg.index_path.parent):
            raise PermissionError("directory is not a private directory of yours")
        return _open_file(cfg.index_path, cfg.home)
    except (OSError, sqlite3.Error) as e:
        _warn(str(e))
        idx = Index(sqlite3.connect(":memory:"))
        idx.refresh(cfg.home)
        return idx
