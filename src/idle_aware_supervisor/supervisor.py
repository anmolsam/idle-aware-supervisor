"""Read-only observation and ownership of directly spawned workers."""

from __future__ import annotations

import json
import os
import random
import secrets
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path

from .backoff import check_seconds
from .config import Config, ServiceConfig
from .ledger import HealthLedger, read_status
from .liveness import PidRecord, Report, State, inspect_service, pid_is_alive, read_pid_file


def check_services(config: Config, name: str | None = None) -> list[Report]:
    history = read_status(config.database)
    reports = []
    for service in config.services:
        if name is not None and name != service.name:
            continue
        last = history.get(service.name)
        reports.append(
            inspect_service(
                service,
                last_exit_code=last.last_exit_code if last else None,
                exited_at=last.last_exit_at if last and last.state == "dead" else None,
            )
        )
    if name is not None and not reports:
        raise ValueError(f"unknown service: {name}")
    return reports


def write_signal(path: Path, data: object) -> None:
    """Publish a whole JSON signal in one rename, even with concurrent readers."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        dir=path.parent, mode="w", encoding="utf-8", delete=False
    ) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(data, stream, allow_nan=False)
            stream.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


@contextmanager
def _exclusive_run(config: Config) -> Iterator[None]:
    config.state_dir.mkdir(parents=True, exist_ok=True)
    with (config.state_dir / "supervisor.lock").open("a") as lock:
        if sys.platform != "win32":
            import fcntl

            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ValueError("another supervisor is using this state directory") from exc
        for service in config.services:
            if not service.command or not service.pid_file:
                raise ValueError(f"run requires a command for {service.name}")
            try:
                record = read_pid_file(service.pid_file)
            except FileNotFoundError:
                continue
            if pid_is_alive(record.pid, record.session_id):
                raise ValueError(f"{service.name} already has a live PID")
        yield


class _ChildMonitor:
    def __init__(self, process: subprocess.Popen[bytes]) -> None:
        self._process = process
        self._buffer = b""
        self._ended: tuple[float, float] | None = None
        self._polled_exit: tuple[float, float] | None = None
        self._thread = threading.Thread(target=self._drain, daemon=True)
        self._thread.start()

    def _drain(self) -> None:
        stream = self._process.stderr
        assert stream is not None
        with stream:
            while chunk := stream.read(8192):
                self._buffer = (self._buffer + chunk)[-16384:]
        # A worker can close stderr before it exits. Only a confirmed exit ends a run.
        self._process.wait()
        self._ended = time.monotonic(), time.time()

    def exited(self) -> bool:
        # Helpers can keep stderr open well beyond the leader's exit.
        if self._polled_exit is None and self._process.poll() is not None:
            self._polled_exit = time.monotonic(), time.time()
        return self._polled_exit is not None

    def collect(self) -> tuple[int, float, float, str]:
        code = self._process.wait()
        observed = self._polled_exit or (time.monotonic(), time.time())
        # A descendant could still hold the pipe after the worker exits.
        self._thread.join(timeout=0.25)
        ended, exited_at = min(observed, self._ended or observed)
        return code, ended, exited_at, self._buffer.decode("utf-8", errors="replace")


@dataclass
class _Child:
    config: ServiceConfig
    process: subprocess.Popen[bytes]
    record: PidRecord
    started: float
    monitor: _ChildMonitor
    status: tuple[State, str] | None = None

    def _signal_group(self, sig: int) -> bool:
        # A group can outlive its leader. A live PID after reaping means reuse.
        pid = self.process.pid
        if self.monitor.exited() and pid_is_alive(pid):
            return False
        try:
            os.killpg(pid, sig)
        except ProcessLookupError:
            return False
        except PermissionError:
            # On macOS a group containing only zombies can report EPERM.
            if sys.platform == "darwin" and self.monitor.exited():
                return False
            raise
        return True

    def has_processes(self) -> bool:
        return not self.monitor.exited() or (sys.platform != "win32" and self._signal_group(0))

    def stop(self, *, force: bool = False) -> None:
        if sys.platform != "win32":
            self._signal_group(signal.SIGKILL if force else signal.SIGTERM)
        elif not self.monitor.exited():
            if force:
                self.process.kill()
            else:
                self.process.terminate()

    def remove_pid(self) -> None:
        path = self.config.pid_file
        if path:
            try:
                if read_pid_file(path) == self.record:
                    path.unlink()
            except (FileNotFoundError, ValueError):
                pass


class Supervisor:
    def __init__(
        self,
        config: Config,
        *,
        emit: Callable[[str], None] | None = None,
        rng: random.Random | None = None,
    ) -> None:
        self.config = config
        self.emit = emit or (lambda message: None)
        self.rng = rng
        self._children: dict[str, _Child] = {}
        self._stop = threading.Event()

    def request_stop(self) -> None:
        self._stop.set()

    def _start(self, service: ServiceConfig, ledger: HealthLedger) -> None:
        assert service.pid_file is not None
        now = time.time()
        decision = ledger.claim_restart(service.name, service.backoff, now=now)
        if decision.alert:
            self.emit(f"{service.name} restart limit reached")
        if not decision.allowed:
            return
        run_id = secrets.token_hex(16)
        env = {**os.environ, "SUPERVISOR_RUN_ID": run_id, "SUPERVISOR_SERVICE": service.name}
        if service.heartbeat_file:
            env["SUPERVISOR_HEARTBEAT_FILE"] = str(service.heartbeat_file)
        else:
            env.pop("SUPERVISOR_HEARTBEAT_FILE", None)
        started = time.monotonic()
        try:
            process = subprocess.Popen(
                service.command,
                cwd=self.config.directory,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                bufsize=0,
                start_new_session=os.name == "posix",
            )
        except OSError as exc:
            ledger.record_exit(
                service.name,
                127,
                0,
                str(exc),
                now=time.time(),
                policy=service.backoff,
                rng=self.rng,
            )
            self.emit(f"{service.name} dead (could not start)")
            return
        record = PidRecord(
            process.pid, run_id, now, process.pid if os.name == "posix" else None
        )
        child = _Child(service, process, record, started, _ChildMonitor(process))
        self._children[service.name] = child
        write_signal(service.pid_file, asdict(record))
        ledger.record_start(service.name, now=now)
        self.emit(f"{service.name} started pid={process.pid}")

    def _finish(self, child: _Child, ledger: HealthLedger, *, intentional: bool) -> None:
        code, ended, exited_at, stderr = child.monitor.collect()
        name = child.config.name
        del self._children[name]
        child.remove_pid()
        ledger.record_exit(
            name,
            code,
            ended - child.started,
            stderr,
            now=exited_at,
            policy=child.config.backoff,
            rng=self.rng,
            intentional=intentional,
        )
        self.emit(f"{name} {'stopped' if intentional else 'dead'} (exit {code})")

    def _poll(self, ledger: HealthLedger) -> None:
        for service in self.config.services:
            if self._stop.is_set():
                break
            child = self._children.get(service.name)
            if child is None:
                self._start(service, ledger)
                continue
            if child.monitor.exited():
                # Don't let helpers from a failed run overlap its replacement.
                child.stop(force=True)
                self._finish(child, ledger, intentional=False)
                continue
            report = inspect_service(service, managed=child.record)
            status = (report.state, report.reason)
            if child.status != status:
                ledger.record_state(report.name, *status, now=time.time())
                self.emit(f"{report.name} {report.state} ({report.reason})")
                child.status = status

    def _shutdown(self, ledger: HealthLedger) -> None:
        deadline = time.monotonic() + self.config.stop_timeout
        running = {name for name, child in self._children.items() if not child.monitor.exited()}
        children = list(self._children.values())
        for child in children:
            child.stop()
        pending = children
        while pending:
            pending = [child for child in pending if child.has_processes()]
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            if pending:
                time.sleep(min(0.01, remaining))
        for child in pending:
            child.stop(force=True)
        for child in children:
            self._finish(child, ledger, intentional=child.config.name in running)

    def run(self, *, once: bool = False, duration: float | None = None) -> None:
        if duration is not None:
            check_seconds("duration", duration, positive=True)
        if once and duration is not None:
            raise ValueError("choose either once or duration")
        with _exclusive_run(self.config), HealthLedger(self.config.database) as ledger:
            deadline = time.monotonic() + duration if duration is not None else None
            try:
                while not self._stop.is_set():
                    self._poll(ledger)
                    delay = self.config.interval
                    if deadline is not None:
                        delay = min(delay, deadline - time.monotonic())
                    if delay <= 0 or self._stop.wait(delay) or once:
                        break
                    if deadline is not None and time.monotonic() >= deadline:
                        break
            finally:
                self._shutdown(ledger)
