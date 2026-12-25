from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from idle_aware_supervisor.config import load_config, write_sample

from .helpers import config_file


def test_sample_paths_and_no_overwrite(tmp_path: Path) -> None:
    path = tmp_path / "project" / "config.json"
    write_sample(path, "state")
    config = load_config(path)
    assert config.state_dir == path.parent / "state"
    assert config.state_dir.is_dir()
    assert not config.database.exists()
    assert config.services[0].command[0] == sys.executable
    assert config.services[0].pid_file == config.state_dir / "worker-a.pid"
    assert config.services[0].heartbeat_file == config.state_dir / "worker-a.json"
    text = path.read_text()
    with pytest.raises(FileExistsError):
        write_sample(path)
    assert path.read_text() == text
    with pytest.raises(ValueError):
        write_sample(path.with_suffix(".toml"))


def test_inherited_and_overridden_policy(tmp_path: Path) -> None:
    config = load_config(
        config_file(
            tmp_path,
            {"name": "a", "heartbeat_file": "a.json", "liveness": {"idle_grace": 900}},
            {"name": "b", "tcp_port": 8080, "backoff": {"multiplier": 3}},
            liveness={"heartbeat_interval": 3, "idle_grace": 90},
            backoff={"base_delay": 2},
            stop_timeout=0,
            interval=2,
        )
    )
    a, b = config.services
    assert a.liveness.idle_grace == 900 and b.liveness.idle_grace == 90
    assert a.liveness.heartbeat_interval == b.liveness.heartbeat_interval == 3
    assert a.backoff.base_delay == b.backoff.base_delay == 2
    assert a.backoff.multiplier == 2 and b.backoff.multiplier == 3
    assert a.pid_file is None and not b.command
    assert config.interval == 2 and config.stop_timeout == 0


def test_toml_or_actionable_error(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text('state_dir = "state"\n[[services]]\nname = "worker-a"\ntcp_port = 8080\n')
    if sys.version_info >= (3, 11):
        assert load_config(path).services[0].tcp_port == 8080
    else:
        with pytest.raises(ValueError, match="JSON"):
            load_config(path)


@pytest.mark.parametrize(
    "service",
    [
        {},
        {"name": "a"},
        {"name": "../escape", "command": ["worker"]},
        {"name": "a", "command": "worker"},
        {"name": "a", "command": []},
        {"name": "a", "command": [False]},
        {"name": "a", "command": ["x", 2]},
        {"name": "a", "tcp_port": -1},
        {"name": "a", "tcp_port": True},
        {"name": "a", "health_url": "file:config.json"},
        {"name": "a", "health_url": "http://user:password@localhost/"},
        {"name": "a", "pid_file": "a", "heartbeat_file": "a"},
        {"name": "a", "pid_file": "supervisor.json"},
        {"name": "a", "command": ["worker"], "extra": True},
    ],
)
def test_invalid_service(tmp_path: Path, service: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        load_config(config_file(tmp_path, service))


@pytest.mark.parametrize(
    "options",
    [
        {"interval": 0},
        {"interval": float("nan")},
        {"stop_timeout": -1},
        {"unknown": 1},
        {"state_dir": True},
        {"liveness": []},
        {"liveness": {"timeout": 3}},
        {"liveness": {"heartbeat_interval": 0}},
        {"liveness": {"stale_timeout": 1}},
        {"liveness": {"idle_grace": -2}},
        {"liveness": {"probe_timeout": 0}},
        {"liveness": {"degrade_on_late": "no"}},
        {"backoff": {"max_restarts": -1}},
        {"backoff": {"max_restarts": 1.5}},
        {"backoff": {"multiplier": 0}},
        {"backoff": {"base_delay": -1}},
        {"backoff": {"alert_cooldown": 0}},
        {"backoff": {"jitter": 1.2}},
        {"backoff": {"window": 0}},
        {"backoff": {"max_delay": float("inf")}},
    ],
)
def test_invalid_options(tmp_path: Path, options: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        load_config(config_file(tmp_path, {"name": "a", "tcp_port": 8080}, **options))


def test_duplicate_and_empty_services(tmp_path: Path) -> None:
    service: dict[str, object] = {"name": "a", "tcp_port": 8080}
    with pytest.raises(ValueError, match="duplicate"):
        load_config(config_file(tmp_path, service, service))
    with pytest.raises(ValueError, match="non-empty"):
        load_config(config_file(tmp_path))
    path = tmp_path / "config.json"
    path.write_text(json.dumps(["unexpected"]))
    with pytest.raises(ValueError):
        load_config(path)


@pytest.mark.parametrize(
    "path", ["supervisor.lock", "health.sqlite", "health.sqlite-wal", "health.sqlite-shm"]
)
def test_signal_paths_cannot_replace_state_files(tmp_path: Path, path: str) -> None:
    with pytest.raises(ValueError, match="distinct"):
        load_config(
            config_file(tmp_path, {"name": "worker-a", "pid_file": f".idle-supervisor/{path}"})
        )


def test_examples_have_identical_settings() -> None:
    root = Path(__file__).resolve().parents[1]
    sample = load_config(root / "examples" / "supervisor.json")
    assert sample.services[0].name == "worker-a"
    if sys.version_info >= (3, 11):
        assert sample == load_config(root / "examples" / "supervisor.toml")
