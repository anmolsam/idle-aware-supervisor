from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from idle_aware_supervisor.config import load_config
from idle_aware_supervisor.ledger import read_status
from idle_aware_supervisor.liveness import pid_is_alive, read_pid_file
from idle_aware_supervisor.supervisor import Supervisor, check_services

from .helpers import cli_env, config_file


def test_short_successful_exit_cannot_borrow_time_from_polling(tmp_path: Path) -> None:
    config = load_config(
        config_file(
            tmp_path,
            {"name": "worker-a", "command": ["{python}", "-S", "-c", "pass"]},
            interval=0.6,
            backoff={"reset_after": 0.45},
        )
    )
    Supervisor(config).run(once=True)
    row = read_status(config.database)["worker-a"]
    assert row.last_exit_code == 0
    assert row.run_duration is not None and row.run_duration < 0.45
    assert row.consecutive_failures == 1
    assert row.last_exit_at is not None and row.next_restart_at == row.last_exit_at + 1


def test_nonzero_child_restarts_then_cap_persists(tmp_path: Path) -> None:
    program = """
import os, sys
with open("attempts", "a") as stream:
    print(os.getpid(), file=stream)
sys.stderr.buffer.write(b"noise"*50000 + b"\\xff error api_key=hidden end\\n")
sys.exit(7)
"""
    config = load_config(
        config_file(
            tmp_path,
            {"name": "worker-a", "command": ["{python}", "-c", program]},
            interval=0.01,
            backoff={"base_delay": 0.02, "max_restarts": 2, "window": 30},
        )
    )
    events: list[str] = []

    def emit(message: str) -> None:
        events.append(message)
        if "limit reached" in message:
            supervisor.request_stop()

    supervisor = Supervisor(config, emit=emit)
    supervisor.run(duration=4)
    attempts = (tmp_path / "attempts").read_text().splitlines()
    assert len(attempts) == 3
    assert all(not pid_is_alive(int(pid)) for pid in attempts)
    assert sum("limit reached" in msg for msg in events) == 1
    assert not (config.state_dir / "worker-a.pid").exists()
    row = read_status(config.database)["worker-a"]
    assert row.last_exit_code == 7 and row.consecutive_failures == 3
    assert row.restart_count == 2 and row.last_restart_at is not None
    assert row.state == "dead" and row.last_exit_at is not None
    assert row.next_restart_at == pytest.approx(row.last_exit_at + 0.08, abs=1e-5, rel=0)
    assert row.run_duration is not None and row.run_duration > 0
    assert len(row.error_snippet) == 512
    assert "hidden" not in row.error_snippet and row.error_snippet.endswith("[redacted] end")
    assert check_services(config)[0].last_exit_code == 7
    Supervisor(config, emit=events.append).run(once=True)
    assert len((tmp_path / "attempts").read_text().splitlines()) == 3
    assert sum("limit reached" in msg for msg in events) == 1


def test_failed_spawn_respects_backoff(tmp_path: Path) -> None:
    config = load_config(
        config_file(
            tmp_path,
            {"name": "worker-a", "command": ["./missing-program"]},
            interval=0.01,
        )
    )
    Supervisor(config).run(once=True)
    row = read_status(config.database)["worker-a"]
    assert row.last_exit_code == 127 and row.consecutive_failures == 1
    assert "missing-program" in row.error_snippet
    Supervisor(config).run(once=True)
    assert read_status(config.database)["worker-a"] == row


def test_observation_only_and_existing_pid_are_never_started(tmp_path: Path) -> None:
    config = load_config(
        config_file(
            tmp_path,
            {"name": "a", "heartbeat_file": "a.json"},
        )
    )
    with pytest.raises(ValueError, match="command"):
        Supervisor(config).run(once=True)
    config = load_config(
        config_file(
            tmp_path,
            {"name": "a", "command": ["./missing-program"], "pid_file": "a.pid"},
        )
    )
    (tmp_path / "a.pid").write_text(str(os.getpid()))
    with pytest.raises(ValueError, match="live PID"):
        Supervisor(config).run(once=True)
    assert pid_is_alive(os.getpid()) and not config.database.exists()


def test_shutdown_escalates_and_reaps_multiple_children(tmp_path: Path) -> None:
    ignore = """
import json, os, signal, time
from pathlib import Path
signal.signal(signal.SIGTERM, signal.SIG_IGN)
heartbeat = Path(os.environ["SUPERVISOR_HEARTBEAT_FILE"])
heartbeat.write_text(json.dumps({"state": "working", "timestamp": time.time()}))
time.sleep(10)
"""
    config = load_config(
        config_file(
            tmp_path,
            *[
                {
                    "name": name,
                    "command": ["{python}", "-c", ignore],
                    "heartbeat_file": f"{name}.json",
                }
                for name in ("a", "b")
            ],
            interval=0.01,
            stop_timeout=0.05,
        )
    )
    events: list[str] = []
    ready: set[str] = set()

    def observe(message: str) -> None:
        events.append(message)
        if " active " in message:
            ready.add(message.split()[0])
            if ready == {"a", "b"}:
                supervisor.request_stop()

    supervisor = Supervisor(config, emit=observe)
    supervisor.run(duration=4)
    assert ready == {"a", "b"}
    pids = [int(msg.split("pid=")[1]) for msg in events if "pid=" in msg]
    assert len(pids) == 2 and not any(pid_is_alive(pid) for pid in pids)
    assert not list(config.state_dir.glob("*.pid"))
    rows = read_status(config.database)
    assert set(rows) == {"a", "b"}
    for row in rows.values():
        assert row.consecutive_failures == row.restart_count == 0
        if sys.platform != "win32":
            assert row.last_exit_code == -signal.SIGKILL


@pytest.mark.skipif(os.name != "posix", reason="uses POSIX process groups and file locks")
@pytest.mark.parametrize("mode", ["crash", "graceful", "stubborn"])
def test_helper_cannot_outlive_its_worker_group(tmp_path: Path, mode: str) -> None:
    import fcntl

    (tmp_path / "helper.py").write_text("""
import fcntl, signal, sys, time
from pathlib import Path

def stop(signum, frame):
    Path("received-term").touch()
    if sys.argv[1] == "graceful":
        time.sleep(0.05)
        Path("flushed").touch()
        raise SystemExit(0)

signal.signal(signal.SIGTERM, stop)
with open("queue.lock", "w") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    print("ready", flush=True)
    time.sleep(8)
""")
    worker = """
import fcntl, json, subprocess, sys, time
from pathlib import Path
if Path("queue.lock").exists():
    with open("queue.lock") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        Path("replacement-acquired-lock").touch()
else:
    helper = subprocess.Popen(
        [sys.executable, "helper.py", sys.argv[1]],
        stdout=subprocess.PIPE,
        stderr=None if sys.argv[1] == "stubborn" else subprocess.DEVNULL,
    )
    assert helper.stdout.readline().strip() == b"ready"
    if sys.argv[1] == "crash":
        raise SystemExit(7)
Path("ready.json").write_text(json.dumps(dict(timestamp=time.time(), state="working")))
time.sleep(8)
"""
    config = load_config(
        config_file(
            tmp_path,
            {
                "name": "consumer",
                "command": ["{python}", "-c", worker, mode],
                "heartbeat_file": "ready.json",
            },
            interval=0.01,
            stop_timeout=0.5,
            backoff={"base_delay": 0, "max_restarts": 1},
        )
    )

    def observe(message: str) -> None:
        if " active " in message or "limit reached" in message:
            supervisor.request_stop()

    supervisor = Supervisor(config, emit=observe)
    started = time.monotonic()
    supervisor.run(duration=4)
    elapsed = time.monotonic() - started
    row = read_status(config.database)["consumer"]
    assert row.last_exit_code == -signal.SIGTERM
    assert row.restart_count == row.consecutive_failures == int(mode == "crash")
    if mode == "crash":
        assert (tmp_path / "replacement-acquired-lock").exists()
    else:
        assert (tmp_path / "received-term").exists()
        assert (tmp_path / "flushed").exists() == (mode == "graceful")
    if mode == "stubborn":
        # The helper kept stderr open through the grace period after the leader died.
        assert row.run_duration is not None
        assert elapsed - row.run_duration > config.stop_timeout / 2
    with (tmp_path / "queue.lock").open() as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)


@pytest.mark.skipif(os.name != "posix", reason="uses POSIX process groups")
def test_reused_leader_pid_does_not_target_another_group(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = load_config(
        config_file(
            tmp_path,
            {"name": "consumer", "command": ["{python}", "-S", "-c", "raise SystemExit(7)"]},
            interval=0.01,
        )
    )

    def unexpected_signal(pid: int, sig: int) -> None:
        pytest.fail(f"sent signal {sig} to reused group {pid}")

    monkeypatch.setattr("idle_aware_supervisor.supervisor.pid_is_alive", lambda pid: True)
    monkeypatch.setattr(os, "killpg", unexpected_signal)

    def observe(message: str) -> None:
        if "dead (exit 7)" in message:
            supervisor.request_stop()

    supervisor = Supervisor(config, emit=observe)
    supervisor.run(duration=4)
    assert read_status(config.database)["consumer"].consecutive_failures == 1


@pytest.mark.skipif(os.name != "posix", reason="uses POSIX process signals")
@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_live_waiting_worker_and_signal_cleanup(tmp_path: Path, sig: signal.Signals) -> None:
    program = """
import json, os, time
from pathlib import Path
record = dict(timestamp=time.time(), state='waiting', pid=os.getpid(),
              run_id=os.environ['SUPERVISOR_RUN_ID'], detail='queue empty')
Path(os.environ['SUPERVISOR_HEARTBEAT_FILE']).write_text(json.dumps(record))
time.sleep(10)
"""
    config = load_config(
        config_file(
            tmp_path,
            {
                "name": "worker-a",
                "command": ["{python}", "-c", program],
                "heartbeat_file": "worker-a.json",
            },
            interval=0.01,
            liveness={"heartbeat_interval": 0.01, "stale_timeout": 0.02, "idle_grace": 30},
        )
    )
    with subprocess.Popen(
        [sys.executable, "-m", "idle_aware_supervisor", "run", "--duration", "5"],
        cwd=tmp_path,
        env=cli_env(),
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as process:
        try:
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline and process.poll() is None:
                if (tmp_path / "worker-a.json").exists():
                    rows = read_status(config.database)
                    if rows.get("worker-a") and rows["worker-a"].state == "idle_wait":
                        break
                time.sleep(0.01)
            else:
                pytest.fail("waiting worker did not become healthy")
            pid_path = config.state_dir / "worker-a.pid"
            record = read_pid_file(pid_path)
            time.sleep(0.06)
            assert pid_is_alive(record.pid)
            assert read_pid_file(pid_path) == record
            report = check_services(config)[0]
            assert report.state == "idle_wait" and report.heartbeat_age is not None
            assert report.heartbeat_age > 0.02
            assert report.detail == "queue empty"
            with pytest.raises(ValueError, match="another supervisor"):
                Supervisor(config).run(once=True)
            process.send_signal(sig)
            out, err = process.communicate(timeout=3)
            assert process.returncode == 0 and not err
            assert out.count("started pid=") == 1 and "idle_wait" in out
            assert not pid_path.exists() and not pid_is_alive(record.pid)
            row = read_status(config.database)["worker-a"]
            assert row.restart_count == row.consecutive_failures == 0
            assert row.next_restart_at is None
            assert check_services(config)[0].state == "dead"
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=3)


def test_crash_loop_leaves_quiet_worker_alone_even_after_stderr_closes(tmp_path: Path) -> None:
    waiting = """
import json, os, time
from pathlib import Path
os.close(2)
path = Path(os.environ["SUPERVISOR_HEARTBEAT_FILE"])
path.write_text(json.dumps(dict(state="waiting", timestamp=time.time())))
time.sleep(8)
"""
    config = load_config(
        config_file(
            tmp_path,
            {
                "name": "queue-consumer",
                "command": ["{python}", "-c", waiting],
                "heartbeat_file": "waiting.json",
            },
            {
                "name": "summarizer",
                "command": ["{python}", "-S", "-c", "raise SystemExit(8)"],
                "backoff": {"base_delay": 0.02, "max_restarts": 2},
            },
            interval=0.01,
            stop_timeout=0.5,
        )
    )
    events: list[str] = []
    reached: set[str] = set()

    def observe(message: str) -> None:
        events.append(message)
        if "limit reached" not in message and "idle_wait" not in message:
            return
        reached.add(message.split()[0])
        if len(reached) == 2:
            snapshot = {row.name: row.state for row in check_services(config)}
            assert snapshot == {"queue-consumer": "idle_wait", "summarizer": "dead"}
            supervisor.request_stop()

    supervisor = Supervisor(config, emit=observe)
    supervisor.run(duration=4)
    assert len(reached) == 2
    assert sum("queue-consumer started" in msg for msg in events) == 1
    assert sum("summarizer started" in msg for msg in events) == 3
    rows = read_status(config.database)
    quiet = rows["queue-consumer"]
    assert quiet.consecutive_failures == quiet.restart_count == 0
    assert quiet.run_duration is not None and quiet.run_duration >= 0.05
    assert rows["summarizer"].consecutive_failures == 3
    assert rows["summarizer"].restart_count == 2
    assert not list(config.state_dir.glob("*.pid"))
