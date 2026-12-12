import getpass
import hashlib
import os
import socket
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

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
        f"STALLED SLOW SHORT_OF_TARGET HOST_DOWN HOST_BACK {TERMINAL_EVENTS}"
    )),
    "pend_warn": (str, ""),
    "pend_repeat": (float, 3.0),
    "pend_check": (str, ""),
    "host_stale": (int, 15),
    "hostname": (str, lambda: socket.gethostname().split(".")[0]),
    "probes_dir": (str, ""),
    "probe_timeout": (int, 20),
    "hook_timeout": (int, 30),
    "walltime_warn": (int, 90),
    "stall_minutes": (int, 0),
    "stall_depth": (int, 4),
    "rate_drop": (int, 25),
    "rate_severe": (int, 30),
    "slow_repeat": (float, 3.0),
    "slow_memory": (int, 14),
    "rate_warmup": (int, 10),
    "rate_window": (int, 20),
    "keep_hours": (int, 48),
    "event_days": (int, 60),
    "slow_check": (str, ""),
    "wait_interval": (int, 20),
    "interval": (int, 60),
    "lease_settle": (int, 2),
    "index": (str, ""),
}


class ConfigError(Exception):
    def __init__(self, file: object, message: str):
        super().__init__(f"{file}: {message}")


@dataclass(frozen=True)
class Config:
    home: Path
    hooks_dir: Path
    probe_dirs: list[Path]
    index_path: Path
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


def _unquote(v: str) -> str:
    v = v.strip()
    if v[:1] in ("'", '"'):
        end = v.find(v[0], 1)
        if end > 0:
            return v[1:end]
    return v.split(" #", 1)[0].strip()


def _read_env_file(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    try:
        text = path.read_text()
    except OSError as e:
        raise ConfigError(path, e.strerror or str(e)) from None
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].lstrip()
        key, sep, value = line.partition("=")
        key = key.strip()
        if sep and key.startswith("MDWATCH_"):
            out[key[8:].lower()] = _unquote(value)
    return out


def _read_toml(path: Path) -> dict[str, object]:
    try:
        with path.open("rb") as f:
            return tomllib.load(f)
    except tomllib.TOMLDecodeError as e:
        raise ConfigError(path, str(e)) from None
    except OSError as e:
        raise ConfigError(path, e.strerror or str(e)) from None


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
    user_home = Path(environ.get("HOME") or Path.home())
    home = Path(environ.get("MDWATCH_HOME") or user_home / ".mdwatch")
    toml_path = home / "config.toml"
    env_path = Path(environ.get("MDWATCH_CONFIG") or user_home / ".config/mdwatch/config.env")

    layers: list[tuple[str, object, dict[str, object]]] = []
    if toml_path.exists():
        data = _read_toml(toml_path)
        layers.append(("config.toml", toml_path, _scalars(data, toml_path)))
    read_env = "MDWATCH_CONFIG" in environ or not toml_path.exists()
    if read_env and env_path.is_file():
        layers.append(("config.env", env_path, _read_env_file(env_path)))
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
                sources[key] = name

    hooks_dir = Path(environ.get("MDWATCH_HOOKS_DIR") or home / "hooks.d")
    probe_dirs = [Path(str(values["probes_dir"]))] if values["probes_dir"] else []
    probe_dirs += [
        home / "probes",
        user_home / ".config/mdwatch/probes.d",
        Path(__file__).resolve().parents[2] / "probes",
    ]
    digest = hashlib.sha1(str(home.resolve()).encode()).hexdigest()[:12]
    index = values["index"] or f"/tmp/mdwatch-{os.getuid()}/index-{digest}.sqlite"
    return Config(home, hooks_dir, probe_dirs, Path(str(index)), values, sources)
