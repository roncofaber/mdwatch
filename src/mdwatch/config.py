import getpass
import hashlib
import json
import os
import re
import socket
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from . import fsutil

TERMINAL_EVENTS = (
    "FINISHED FAILED TIMEOUT CANCELLED OUT_OF_MEMORY OUT_OF_TIME NODE_FAIL PREEMPTED BOOT_FAIL DEADLINE"
)

SETTINGS: dict[str, tuple[type, object]] = {
    "user": (str, getpass.getuser),
    "clusters": (str, ""),
    "ntfy_topic": (str, ""),
    "ntfy_url": (str, "https://ntfy.sh"),
    "ntfy_states": (str, (
        "STARTED REQUEUED PENDING_TOO_LONG DEPENDENCY_NEVER_SATISFIED NEAR_TIMEOUT "
        f"STALLED SLOW SHORT_OF_TARGET HOST_DOWN HOST_BACK HOST_SLURM_DOWN HOST_SLURM_OK CLUSTER_SLOW CLUSTER_RECOVERED JOB_MOVED MOVE_DID_NOT_START "
        f"{TERMINAL_EVENTS}"
    )),
    "pend_warn": (str, ""),
    "pend_repeat": (float, 3.0),
    "pend_check": (str, ""),
    "pend_move": (str, ""),
    "submit_cmd": (str, "sbatch"),
    "hardware_probe_nodes": (int, 2),
    "pend_move_after": (int, 10),
    "pend_move_every": (int, 15),
    "host_stale": (int, 15),
    "hostname": (str, lambda: socket.gethostname().split(".")[0]),
    "probes_dir": (str, ""),
    "probe_timeout": (int, 20),
    "check_timeout": (int, 120),
    "hook_timeout": (int, 30),
    "walltime_warn": (int, 90),
    "stall_minutes": (int, 0),
    "stall_depth": (int, 4),
    "rate_drop": (int, 25),
    "slow_windows": (int, 2),
    "rate_severe": (int, 30),
    "slow_repeat": (float, 3.0),
    "slow_memory": (int, 14),
    "rate_warmup": (int, 10),
    "rate_window": (int, 20),
    "target_margin": (int, 0),
    "rate_baseline": (int, 3),
    "healthy_samples": (int, 12),
    "cluster_slow_jobs": (int, 3),
    "cluster_slow_share": (int, 60),
    "cluster_drop": (int, 8),
    "peer_drop": (int, 15),
    "keep_hours": (int, 48),
    "event_days": (int, 60),
    "slow_check": (str, ""),
    "excluded_cmd": (str, ""),
    "wait_interval": (int, 20),
    "interval": (int, 60),
    "lease_settle": (int, 2),
    "attention_timeout": (int, 30),
    "attention_days": (int, 14),
    "index": (str, ""),
}

_POSITIVE = ("probe_timeout", "check_timeout", "hardware_probe_nodes", "slow_windows")


class ConfigError(Exception):
    def __init__(self, file: object, message: str):
        super().__init__(f"{file}: {message}")


@dataclass(frozen=True)
class Config:
    home: Path
    hooks_dir: Path
    probe_dirs: list[Path]
    index_path: Path
    hook_env: dict[str, str]
    values: dict[str, object]
    sources: dict[str, str]

    def get(self, key: str) -> object:
        return self.values[key]


def _coerce(key: str, raw: object, file: object) -> object:
    typ = SETTINGS[key][0]
    ok = False
    value: object = raw
    if isinstance(raw, str):
        try:
            value = raw if typ is str else typ(raw.strip())
            ok = True
        except ValueError:
            pass
    elif not isinstance(raw, bool):
        if typ is float and isinstance(raw, (int, float)):
            value, ok = float(raw), True
        elif typ is int and isinstance(raw, int):
            ok = True
    if not ok:
        raise ConfigError(file, f"{key}: expected {typ.__name__}, got {raw!r}")
    return value


def toml_str(v: str) -> str:
    return json.dumps(v, ensure_ascii=False).replace("\x7f", "\\u007f")


def mdwatch_home(environ: Mapping[str, str] = os.environ) -> Path:
    return Path(environ.get("MDWATCH_HOME") or Path(environ.get("HOME") or Path.home()) / ".mdwatch")


def set_setting(home: Path, key: str, raw: str) -> None:
    """Write KEY = VALUE among the top-level settings of config.toml, before any table."""
    if key not in SETTINGS:
        raise ConfigError("mdwatch config", f"unknown setting: {key}")
    value = _coerce(key, raw, "mdwatch config")
    if key in _POSITIVE and value <= 0:
        raise ConfigError("mdwatch config", f"{key}: must be greater than 0, got {raw!r}")
    line = f"{key} = {toml_str(value) if isinstance(value, str) else value}"
    path = home / "config.toml"
    try:
        lines = path.read_text().splitlines()
    except FileNotFoundError:
        lines = []
    top = next((i for i, ln in enumerate(lines) if ln.lstrip().startswith("[")), len(lines))
    found = [i for i in range(top) if re.match(rf"\s*{re.escape(key)}\s*=", lines[i])]
    if found:
        lines[found[0]] = line
    else:
        at = top
        while at > 0 and not lines[at - 1].strip():
            at -= 1
        lines.insert(at, line)
    text = "\n".join(lines) + "\n"
    try:
        tomllib.loads(text)
    except tomllib.TOMLDecodeError as e:
        raise ConfigError(path, f"not written, the result would not parse: {e}") from None
    fsutil.atomic_write(path, text)


def _read_toml(path: Path) -> dict[str, object]:
    try:
        with path.open("rb") as f:
            return tomllib.load(f)
    except tomllib.TOMLDecodeError as e:
        raise ConfigError(path, str(e)) from None
    except OSError as e:
        raise ConfigError(path, e.strerror or str(e)) from None


def _hook_env(data: dict[str, object], path: Path) -> dict[str, str]:
    table = data.get("hook_env", {})
    if not isinstance(table, dict):
        raise ConfigError(path, f"hook_env: expected a table, got {table!r}")
    for key, value in table.items():
        if not isinstance(value, str):
            hint = (f"; {key} is a setting: move it above [hook_env], or run mdwatch config set {key} VALUE"
                    if key in SETTINGS else "")
            raise ConfigError(path, f"hook_env.{key}: expected str, got {value!r}{hint}")
    return dict(table)


def _scalars(data: dict[str, object], path: Path) -> dict[str, object]:
    out = {}
    for key, value in data.items():
        if isinstance(value, dict):
            continue
        if key not in SETTINGS:
            raise ConfigError(path, f"unknown setting: {key}")
        out[key] = value
    return out


def load_config(environ: Mapping[str, str] = os.environ) -> Config:
    home = mdwatch_home(environ)
    toml_path = home / "config.toml"

    layers: list[tuple[str, object, dict[str, object]]] = []
    hook_env: dict[str, str] = {}
    if toml_path.exists():
        data = _read_toml(toml_path)
        layers.append(("config.toml", toml_path, _scalars(data, toml_path)))
        hook_env = _hook_env(data, toml_path)
    envvars = {k[8:].lower(): v for k, v in environ.items() if k.startswith("MDWATCH_")}
    layers.append(("env", "environment", envvars))

    values: dict[str, object] = {}
    sources: dict[str, str] = {}
    for key, (_, default) in SETTINGS.items():
        values[key] = default() if callable(default) else default
        sources[key] = "default"
    for name, file, found in layers:
        for key, raw in found.items():
            if key in SETTINGS:
                values[key] = _coerce(key, raw, file)
                if key in _POSITIVE and values[key] <= 0:
                    raise ConfigError(file, f"{key}: must be greater than 0, got {raw!r}")
                sources[key] = name

    hooks_dir = home / "hooks.d"
    probe_dirs = [Path(str(values["probes_dir"]))] if values["probes_dir"] else []
    probe_dirs += [
        home / "probes",
        Path(__file__).resolve().parents[2] / "probes",
    ]
    digest = hashlib.sha1(str(home.resolve()).encode()).hexdigest()[:12]
    index = values["index"] or f"/tmp/mdwatch-{os.getuid()}/index-{digest}.sqlite"
    return Config(home, hooks_dir, probe_dirs, Path(str(index)), hook_env, values, sources)
