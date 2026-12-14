import json
import os
import subprocess
import sys
from pathlib import Path

from . import fsutil
from .config import Config
from .journal import Journal, job_event_id
from .tags import tag_value

HIGH_STATES = frozenset({
    "FAILED", "TIMEOUT", "OUT_OF_MEMORY", "NODE_FAIL", "BOOT_FAIL", "STALLED",
    "PENDING_TOO_LONG", "DEPENDENCY_NEVER_SATISFIED", "SLOW", "SHORT_OF_TARGET",
})
LOW_STATES = frozenset({"STARTED", "SUBMITTED"})


def _flat(value: str) -> str:
    return value.replace("\t", " ").replace("\n", " ")


class Emitter:
    def __init__(self, cfg: Config, journal: Journal, epoch: int):
        self.cfg = cfg
        self.journal = journal
        self.epoch = epoch
        self.queue: list[tuple[int, str, str]] = []

    def emit(self, jobid: str, name: str, state: str, n: int, fields: dict[str, str]) -> Path:
        cfg = self.cfg
        ts = fsutil.iso(fsutil.now())
        cluster = str(cfg.get("clusters")) or "local"
        body = {
            "timestamp": ts, "cluster": cluster, "user": str(cfg.get("user")),
            "jobid": jobid, "name": _flat(name), "state": state,
        }
        body.update({k: _flat(v) for k, v in fields.items() if v})
        text = "{\n" + ",\n".join(f"  {json.dumps(k)}: {json.dumps(v)}" for k, v in body.items()) + "\n}\n"
        path = cfg.home / "events" / f"{ts.replace(':', '')}_{jobid}_{state}.json"
        fsutil.atomic_write(path, text)
        try:
            self.journal.append("job_event", body, id=job_event_id(cluster, jobid, state, n), epoch=self.epoch)
        except OSError as e:
            print(f"mdwatch: journal write failed for {jobid} {state}: {e}", file=sys.stderr)
        print(f"event: {path}", flush=True)
        self._run_hooks(path, state)
        return path

    def _run_hooks(self, event_file: Path, state: str) -> None:
        hooks_dir = self.cfg.hooks_dir
        if not hooks_dir.is_dir():
            return
        env = {
            **os.environ,
            "MDWATCH_NTFY_TOPIC": str(self.cfg.get("ntfy_topic")),
            "MDWATCH_NTFY_URL": str(self.cfg.get("ntfy_url")),
            **self.cfg.hook_env,
            "MDWATCH_EVENT_FILE": str(event_file),
            "MDWATCH_HOME": str(self.cfg.home),
        }
        for hook in sorted(hooks_dir.iterdir()):
            if not (hook.is_file() and os.access(hook, os.X_OK)):
                continue
            wanted = _wanted_states(hook)
            if wanted and state not in wanted:
                continue
            try:
                with event_file.open("rb") as stdin:
                    subprocess.Popen(
                        ["timeout", str(self.cfg.get("hook_timeout")), str(hook)],
                        stdin=stdin, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                        env=env, start_new_session=True,
                    )
            except OSError as e:
                print(f"mdwatch: hook {hook} failed to start: {e}", file=sys.stderr)

    def notify(self, jobid: str, name: str, state: str, detail: str, tags: list[str]) -> None:
        if not self.cfg.get("ntfy_topic"):
            return
        policy = tag_value(tags, "notify")
        if policy == "off":
            return
        if state not in str(self.cfg.get("ntfy_states")).split() and policy not in ("high", "urgent"):
            return
        prio = 4 if state in HIGH_STATES else 2 if state in LOW_STATES else 3
        if policy == "high" and prio < 4:
            prio = 4
        if policy == "urgent":
            prio = 5
        self.queue.append((prio, state, f"job {jobid} ({name}): {state}{' ' + detail if detail else ''}"))

    def host_event(self, host: str, state: str, fields: dict[str, str] | None = None) -> None:
        try:
            self.journal.append("host_event", {"host_name": host, "state": state, **(fields or {})},
                                epoch=self.epoch)
        except OSError as e:
            print(f"mdwatch: journal write failed for host {host} {state}: {e}", file=sys.stderr)

    def notify_host(self, state: str, text: str) -> None:
        if not self.cfg.get("ntfy_topic") or state not in str(self.cfg.get("ntfy_states")).split():
            return
        self.queue.append((4 if state in ("HOST_DOWN", "CLUSTER_SLOW") else 3, state, text))

    def flush(self) -> None:
        if not self.queue:
            return
        prio = max(p for p, _, _ in self.queue)
        title = f"mdwatch: {self.queue[0][1]}" if len(self.queue) == 1 else f"mdwatch: {len(self.queue)} job events"
        body = "\n".join(m for _, _, m in self.queue)
        url = f"{self.cfg.get('ntfy_url')}/{self.cfg.get('ntfy_topic')}"
        try:
            subprocess.run(
                ["curl", "-s", "-m", "10", "-H", f"Title: {title}", "-H", f"Priority: {prio}",
                 "--data-binary", body, url],
                stdout=subprocess.DEVNULL, check=False,
            )
        except OSError:
            pass
        self.queue = []


def _wanted_states(hook: Path) -> list[str]:
    try:
        with hook.open("r", errors="replace") as f:
            for _, line in zip(range(20), f, strict=False):
                s = line.strip()
                if s.startswith("#"):
                    key, sep, rest = s.lstrip("#").lstrip().partition("mdwatch-states:")
                    if sep and not key:
                        return rest.split()
    except OSError:
        pass
    return []
