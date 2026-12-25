from __future__ import annotations

import json
import os
import time
from pathlib import Path

import pytest

from idle_aware_supervisor import __version__
from idle_aware_supervisor.cli import main
from idle_aware_supervisor.config import Config
from idle_aware_supervisor.liveness import Report, classify

from .helpers import cli, config_file


def test_command_help_version_and_init(tmp_path: Path) -> None:
    help_text = cli(tmp_path, "--help").stdout
    assert all(
        name in help_text
        for name in ("init", "check", "watch", "run", "budget", "status", "mcp")
    )
    assert cli(tmp_path, "--version").stdout.strip() == __version__
    cli(tmp_path, "init", "--state-dir", "state")
    path = tmp_path / "supervisor.json"
    assert path.exists() and (tmp_path / "state").is_dir()
    assert cli(tmp_path, "init", expected=2).stderr
    status = cli(tmp_path, "status", "--json")
    assert json.loads(status.stdout) == {"services": []}
    assert list((tmp_path / "state").iterdir()) == []
    check = cli(tmp_path, "check", "-c", path.name, "--json", expected=1)
    assert json.loads(check.stdout)["services"][0]["state"] == "dead"
    run = cli(tmp_path, "run", "--once", "--interval", "0.2")
    assert "worker-a started" in run.stdout and "worker-a stopped" in run.stdout
    health = json.loads(cli(tmp_path, "status", "--json").stdout)["services"][0]
    assert health["name"] == "worker-a" and health["restart_count"] == 0
    assert health["state"] == "dead" and health["reason"] == "stopped by supervisor"
    assert "worker-a dead" in cli(tmp_path, "status").stdout
    assert "dead" in cli(tmp_path, "check", expected=1).stdout


def test_check_watch_and_degraded_exit_code(tmp_path: Path) -> None:
    config_file(tmp_path, {"name": "queue-consumer", "heartbeat_file": "hb", "pid_file": "pid"})
    (tmp_path / "pid").write_text(str(os.getpid()))
    (tmp_path / "hb").write_text(json.dumps({"state": "idle", "timestamp": time.time()}))
    assert "idle_wait" in cli(tmp_path, "check").stdout
    watch = cli(tmp_path, "watch", "--iterations", "3", "--interval", "0.01", "--json")
    assert len(watch.stdout.splitlines()) == 1
    assert json.loads(watch.stdout)["services"][0]["state"] == "idle_wait"
    (tmp_path / "hb").write_text("broken")
    bad = cli(tmp_path, "check", "--json", expected=1)
    assert json.loads(bad.stdout)["services"][0]["state"] == "degraded"
    assert not (tmp_path / ".idle-supervisor").exists()


def test_watch_only_emits_state_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    path = config_file(tmp_path, {"name": "a", "heartbeat_file": "hb"}, interval=0.001)
    states = iter([True, True, False, False, True])

    def observe(config: Config) -> list[Report]:
        return [classify(config.services[0].name, process_alive=next(states))]

    monkeypatch.setattr("idle_aware_supervisor.cli.check_services", observe)
    assert main(["watch", "-c", str(path), "--iterations", "5"]) == 0
    assert [line.split()[1] for line in capsys.readouterr().out.splitlines()] == [
        "active",
        "dead",
        "active",
    ]


def test_budget_input_sources_and_failures(tmp_path: Path) -> None:
    args = [
        "budget",
        "--context-window",
        "20",
        "--margin",
        "2",
        "--thinking-budget",
        "50",
        "--min-output",
        "5",
    ]
    (tmp_path / "prompt.txt").write_text("abcde")
    for flag, value in (
        ("--prompt-file", "prompt.txt"),
        ("--prompt", "abcde"),
        ("--prompt-tokens", "2"),
    ):
        data = json.loads(cli(tmp_path, *args, flag, value, "--json").stdout)
        assert data == {
            "context_window": 20,
            "prompt_tokens": 2,
            "margin": 2,
            "max_tokens": 16,
            "thinking_tokens": 11,
            "visible_tokens": 5,
        }
    assert "max_tokens=18" in cli(tmp_path, *args, "--prompt", "").stdout
    failure = cli(tmp_path, *args, "--prompt-tokens", "20", "--json", expected=2)
    assert not failure.stdout and "Prompt too large" in failure.stderr
    assert cli(tmp_path, *args, "--prompt", "a", "--prompt-tokens", "1", expected=2).stderr


@pytest.mark.parametrize(
    "args",
    [
        ["check"],
        ["run", "--duration", "0"],
        ["run", "--once", "--duration", "1"],
        ["watch", "--iterations", "0"],
        ["watch", "--interval", "nan"],
    ],
)
def test_argument_errors(tmp_path: Path, args: list[str]) -> None:
    if args[0] != "check":
        config_file(tmp_path, {"name": "worker-a", "command": ["./missing"]})
    error = cli(tmp_path, *args, expected=2)
    assert error.stderr and "Traceback" not in error.stderr


def test_run_for_bounded_duration(tmp_path: Path) -> None:
    config_file(
        tmp_path, {"name": "worker-a", "command": ["{python}", "-c", "raise SystemExit(9)"]}
    )
    cli(tmp_path, "run", "--duration", "0.25", "--interval", "0.01")
    record = json.loads(cli(tmp_path, "status", "--json").stdout)["services"][0]
    assert record["last_exit_code"] == 9
    assert record["consecutive_failures"] == 1


def test_wait_before_first_managed_run_and_nested_signal_error(tmp_path: Path) -> None:
    cli(tmp_path, "init")
    heartbeat = tmp_path / ".idle-supervisor" / "worker-a.json"
    heartbeat.write_text(json.dumps({"state": "waiting", "timestamp": time.time()}))
    data = json.loads(cli(tmp_path, "check", "--json").stdout)
    assert data["services"][0]["state"] == "idle_wait"
    heartbeat.write_text("[" * 20000 + "0" + "]" * 20000)
    failure = cli(tmp_path, "check", "--json", expected=1)
    assert not failure.stderr
    assert json.loads(failure.stdout)["services"][0]["state"] == "dead"
    (tmp_path / "supervisor.json").write_text(heartbeat.read_text())
    invalid = cli(tmp_path, "check", "--json", expected=2)
    assert "Traceback" not in invalid.stderr


def test_init_does_not_publish_a_broken_config(tmp_path: Path) -> None:
    (tmp_path / "state").write_text("unchanged")
    cli(tmp_path, "init", "--state-dir", "state", expected=2)
    assert not (tmp_path / "supervisor.json").exists()
    assert (tmp_path / "state").read_text() == "unchanged"
    cli(tmp_path, "init", "--state-dir", ".", "--config", "worker-a.json", expected=2)
    assert not (tmp_path / "worker-a.json").exists()
