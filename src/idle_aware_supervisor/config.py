"""Validated JSON and optional standard-library TOML configuration."""

from __future__ import annotations

import json
import re
import sys
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from typing import Any

from .backoff import BackoffPolicy, check_seconds
from .liveness import LivenessPolicy, validate_health_url

DEFAULT_CONFIG = Path("supervisor.json")
DEFAULT_STATE = ".idle-supervisor"


@dataclass(frozen=True)
class ServiceConfig:
    name: str
    command: tuple[str, ...] = ()
    heartbeat_file: Path | None = None
    pid_file: Path | None = None
    tcp_host: str = "127.0.0.1"
    tcp_port: int | None = None
    health_url: str | None = None
    liveness: LivenessPolicy = LivenessPolicy()
    backoff: BackoffPolicy = BackoffPolicy()


@dataclass(frozen=True)
class Config:
    directory: Path
    state_dir: Path
    services: tuple[ServiceConfig, ...]
    interval: float = 1.0
    stop_timeout: float = 5.0

    @property
    def database(self) -> Path:
        return self.state_dir / "health.sqlite"


def _options(data: object, label: str, keys: set[str]) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise ValueError(f"{label} must be an object")
    unknown = data.keys() - keys
    if unknown:
        raise ValueError(f"unknown {label} options: {', '.join(sorted(unknown))}")
    return data


def _string(value: object, label: str) -> str:
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise ValueError(f"{label} must be a non-empty string")
    return value


def _service(
    raw: object,
    directory: Path,
    state_dir: Path,
    liveness: LivenessPolicy,
    backoff: BackoffPolicy,
) -> ServiceConfig:
    data = _options(raw, "service", {field.name for field in fields(ServiceConfig)})
    name = _string(data.get("name"), "name")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", name):
        raise ValueError(f"invalid service name: {name}")
    command: tuple[str, ...] = ()
    if "command" in data:
        argv = data["command"]
        if not isinstance(argv, list) or not argv:
            raise ValueError("command must be a non-empty array of strings")
        if any(not isinstance(arg, str) or "\x00" in arg for arg in argv):
            raise ValueError("command arguments must be strings without null bytes")
        program = _string(argv[0], "executable")
        command = (sys.executable if program == "{python}" else program, *argv[1:])

    pid_file = state_dir / f"{name}.pid" if command else None
    if "pid_file" in data:
        pid_file = directory / _string(data["pid_file"], "pid_file")
    heartbeat_file = None
    if "heartbeat_file" in data:
        heartbeat_file = directory / _string(data["heartbeat_file"], "heartbeat_file")
    port = data.get("tcp_port")
    if port is not None and (type(port) is not int or not 1 <= port <= 65535):
        raise ValueError("tcp_port must be an integer from 1 to 65535")
    host = _string(data.get("tcp_host", "127.0.0.1"), "tcp_host")
    url = None
    if "health_url" in data:
        url = _string(data["health_url"], "health_url")
        validate_health_url(url)
    if not any((pid_file, heartbeat_file, port, url)):
        raise ValueError(f"{name} needs a command, PID file, heartbeat or probe")
    live = asdict(liveness)
    live.update(_options(data.get("liveness", {}), "liveness", set(live)))
    retry = asdict(backoff)
    retry.update(_options(data.get("backoff", {}), "backoff", set(retry)))
    return ServiceConfig(
        name,
        command,
        heartbeat_file,
        pid_file,
        host,
        port,
        url,
        LivenessPolicy(**live),
        BackoffPolicy(**retry),
    )


def load_config(path: Path) -> Config:
    path = path.resolve()
    try:
        if path.suffix.lower() == ".toml":
            if sys.version_info >= (3, 11):
                import tomllib

                raw = tomllib.loads(path.read_text(encoding="utf-8"))
            else:
                raise ValueError("TOML requires Python 3.11 or later. Use JSON on Python 3.10.")
        else:
            raw = json.loads(path.read_text(encoding="utf-8"))
    except RecursionError as exc:
        raise ValueError("config nesting is too deep") from exc
    return _parse_config(path, raw)


def _parse_config(path: Path, raw: object) -> Config:
    data = _options(
        raw,
        "config",
        {"state_dir", "services", "interval", "stop_timeout", "liveness", "backoff"},
    )
    directory = path.parent
    state_dir = directory / _string(data.get("state_dir", DEFAULT_STATE), "state_dir")
    interval = data.get("interval", 1.0)
    stop_timeout = data.get("stop_timeout", 5.0)
    check_seconds("interval", interval, positive=True)
    check_seconds("stop_timeout", stop_timeout)
    liveness = LivenessPolicy(
        **_options(data.get("liveness", {}), "liveness", set(asdict(LivenessPolicy())))
    )
    backoff = BackoffPolicy(
        **_options(data.get("backoff", {}), "backoff", set(asdict(BackoffPolicy())))
    )
    rows = data.get("services")
    if not isinstance(rows, list) or not rows:
        raise ValueError("services must be a non-empty array")
    services = tuple(_service(row, directory, state_dir, liveness, backoff) for row in rows)
    if len({s.name for s in services}) != len(services):
        raise ValueError("duplicate service name")
    config = Config(directory, state_dir, services, interval, stop_timeout)
    reserved = {
        state_dir.resolve(),
        (state_dir / "supervisor.lock").resolve(),
        config.database.resolve(),
        config.database.with_suffix(".sqlite-shm").resolve(),
        config.database.with_suffix(".sqlite-wal").resolve(),
    }
    if path in reserved or path in state_dir.resolve().parents:
        raise ValueError("config path conflicts with supervisor state")
    reserved.add(path)
    for service in services:
        for signal_path in (service.pid_file, service.heartbeat_file):
            if signal_path:
                target = signal_path.resolve()
                if target in reserved:
                    raise ValueError("PID, heartbeat, ledger and config paths must be distinct")
                reserved.add(target)
    return config


def write_sample(path: Path, state_dir: str = DEFAULT_STATE) -> None:
    if path.suffix.lower() == ".toml":
        raise ValueError("init writes JSON. Choose a .json file.")
    state = Path(_string(state_dir, "state_dir"))
    sample = {
        "state_dir": str(state),
        "interval": 1,
        "liveness": {"heartbeat_interval": 5, "idle_grace": 120, "stale_timeout": 30},
        "backoff": {"base_delay": 1, "max_delay": 60, "max_restarts": 5, "window": 60},
        "services": [
            {
                "name": "worker-a",
                "command": ["{python}", "-m", "idle_aware_supervisor.demo_worker"],
                "heartbeat_file": str(state / "worker-a.json"),
            }
        ],
    }
    if path.exists():
        raise FileExistsError(f"config already exists: {path}")
    config = _parse_config(path.resolve(), sample)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as stream:
        json.dump(sample, stream, indent=2)
        stream.write("\n")
