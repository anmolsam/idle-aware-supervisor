"""Classify explicit worker signals without consulting activity logs."""

from __future__ import annotations

import http.client
import json
import os
import socket
import stat
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal
from urllib.parse import urlsplit

from .backoff import check_seconds

if TYPE_CHECKING:
    from .config import ServiceConfig

State = Literal["active", "idle_wait", "degraded", "dead"]


@dataclass(frozen=True)
class LivenessPolicy:
    heartbeat_interval: float = 15.0
    idle_grace: float = 300.0
    stale_timeout: float = 60.0
    probe_timeout: float = 1.0
    degrade_on_late: bool = True
    degrade_on_probe_failure: bool = True

    def __post_init__(self) -> None:
        check_seconds("heartbeat_interval", self.heartbeat_interval, positive=True)
        check_seconds("idle_grace", self.idle_grace)
        check_seconds("stale_timeout", self.stale_timeout, positive=True)
        check_seconds("probe_timeout", self.probe_timeout, positive=True)
        if self.stale_timeout < self.heartbeat_interval:
            raise ValueError("stale_timeout must be at least heartbeat_interval")
        for key in ("degrade_on_late", "degrade_on_probe_failure"):
            if type(getattr(self, key)) is not bool:
                raise ValueError(f"{key} must be a boolean")


@dataclass(frozen=True)
class Heartbeat:
    timestamp: float
    state: str
    detail: str | None = None
    pid: int | None = None
    run_id: str | None = None

    def __post_init__(self) -> None:
        check_seconds("timestamp", self.timestamp)
        if self.state not in ("working", "idle", "waiting"):
            raise ValueError("heartbeat state must be working, idle or waiting")
        if self.detail is not None and not isinstance(self.detail, str):
            raise ValueError("heartbeat detail must be a string")
        _check_identity(self.pid, self.run_id)


def _check_identity(pid: int | None, run_id: str | None) -> None:
    if pid is not None and (type(pid) is not int or not 0 < pid <= 2**31 - 1):
        raise ValueError("invalid PID")
    if run_id is not None and (not isinstance(run_id, str) or not run_id):
        raise ValueError("invalid run_id")


@dataclass(frozen=True)
class PidRecord:
    pid: int
    run_id: str | None = None
    started_at: float | None = None
    session_id: int | None = None

    def __post_init__(self) -> None:
        if self.pid is None:
            raise ValueError("missing PID")
        _check_identity(self.pid, self.run_id)
        _check_identity(self.session_id, None)
        if self.started_at is not None:
            check_seconds("started_at", self.started_at)

    def matches(self, heartbeat: Heartbeat) -> bool:
        if heartbeat.pid is not None and heartbeat.pid != self.pid:
            return False
        if heartbeat.run_id and self.run_id and heartbeat.run_id != self.run_id:
            return False
        if self.started_at is None:
            return True
        # Compare at the precision supplied by the worker.
        start = int(self.started_at) if type(heartbeat.timestamp) is int else self.started_at
        return heartbeat.timestamp >= start


@dataclass(frozen=True)
class Report:
    name: str
    state: State
    reason: str
    process_alive: bool | None
    heartbeat_state: str | None
    heartbeat_age: float | None
    tcp_ok: bool | None
    http_ok: bool | None
    last_exit_code: int | None
    detail: str | None


def _read_signal(path: Path) -> object:
    if not stat.S_ISREG(path.stat().st_mode):
        raise ValueError("signal must be a regular file")
    with path.open("rb") as stream:
        data = stream.read(65537)
    if len(data) > 65536:
        raise ValueError("signal file exceeds 64 KiB")
    try:
        return json.loads(data)
    except RecursionError as exc:
        raise ValueError("signal nesting is too deep") from exc


def read_heartbeat(path: Path) -> Heartbeat:
    data = _read_signal(path)
    if not isinstance(data, dict) or "timestamp" not in data or "state" not in data:
        raise ValueError("heartbeat requires timestamp and state")
    return Heartbeat(
        data["timestamp"],
        data["state"],
        data.get("detail"),
        data.get("pid"),
        data.get("run_id"),
    )


def read_pid_file(path: Path) -> PidRecord:
    data = _read_signal(path)
    if type(data) is int:
        return PidRecord(data)
    if not isinstance(data, dict) or "pid" not in data:
        raise ValueError("expected a PID or JSON PID record")
    return PidRecord(
        data["pid"], data.get("run_id"), data.get("started_at"), data.get("session_id")
    )


def pid_is_alive(pid: int, session_id: int | None = None) -> bool:
    """Probe a positive PID and, if known, verify its original session."""
    if type(pid) is not int or not 0 < pid <= 2**31 - 1:
        return False
    try:
        if sys.platform == "win32":
            # On this platform os.kill(pid, 0) terminates the target.
            import _winapi

            handle = _winapi.OpenProcess(_winapi.SYNCHRONIZE, False, pid)
            try:
                return _winapi.WaitForSingleObject(handle, 0) == _winapi.WAIT_TIMEOUT
            finally:
                _winapi.CloseHandle(handle)
        os.kill(pid, 0)
        if session_id is not None and hasattr(os, "getsid"):
            return os.getsid(pid) == session_id
    except PermissionError:
        return True
    except (ProcessLookupError, OverflowError):
        return False
    except OSError as exc:
        if getattr(exc, "winerror", None) == 87:
            return False
        raise
    return True


def check_tcp(host: str, port: int, timeout: float = 1.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except (OSError, ValueError, OverflowError):
        return False


def validate_health_url(url: str) -> None:
    parts = urlsplit(url)
    if (
        parts.scheme not in ("http", "https")
        or not parts.hostname
        or parts.username is not None
        or parts.port == 0
        or parts.fragment
    ):
        raise ValueError("health_url must be an HTTP(S) URL without credentials or fragment")


def check_http(url: str, timeout: float = 1.0) -> bool:
    """Issue one GET directly to the configured endpoint. Redirects are failures."""
    try:
        validate_health_url(url)
        parts = urlsplit(url)
        client = (
            http.client.HTTPSConnection
            if parts.scheme == "https"
            else http.client.HTTPConnection
        )
        connection = client(parts.hostname or "", parts.port, timeout=timeout)
        try:
            resource = parts.path or "/"
            if parts.query:
                resource += "?" + parts.query
            connection.request("GET", resource)
            with connection.getresponse() as response:
                return 200 <= response.status < 300
        finally:
            connection.close()
    except (OSError, ValueError, OverflowError, http.client.HTTPException):
        return False


def classify(
    name: str,
    *,
    process_alive: bool | None = None,
    heartbeat: Heartbeat | None = None,
    heartbeat_error: str | None = None,
    pid_error: str | None = None,
    tcp_ok: bool | None = None,
    http_ok: bool | None = None,
    last_exit_code: int | None = None,
    now: float | None = None,
    policy: LivenessPolicy = LivenessPolicy(),
) -> Report:
    """Apply the decision table to a snapshot. None represents an absent signal."""
    now = time.time() if now is None else now
    age = now - heartbeat.timestamp if heartbeat else None
    waiting = heartbeat is not None and heartbeat.state in ("waiting", "idle")
    fresh_for = policy.heartbeat_interval + (policy.idle_grace if waiting else 0)
    if age is not None and age < 0:
        heartbeat_error = "heartbeat timestamp is in the future"
    fresh = age is not None and age <= fresh_for and not heartbeat_error
    late = age is not None and age <= policy.stale_timeout and not fresh and not heartbeat_error
    problems: list[str] = []
    if pid_error:
        problems.append(pid_error)
    if heartbeat_error:
        problems.append(heartbeat_error)
    elif age is not None and not fresh:
        if not late:
            problems.append("heartbeat stale")
        elif policy.degrade_on_late:
            problems.append("heartbeat late")
    evidence = process_alive or tcp_ok or http_ok or fresh or late
    if policy.degrade_on_probe_failure or not evidence:
        if tcp_ok is False:
            problems.append("TCP probe failed")
        if http_ok is False:
            problems.append("HTTP probe failed")

    state: State
    if process_alive is False:
        state, reason = "dead", pid_error or "process exited or PID no longer matches"
    elif not evidence:
        state, reason = "dead", ", ".join(problems) or "no live signals"
    elif problems:
        state, reason = "degraded", ", ".join(problems)
    elif waiting:
        state, reason = "idle_wait", "worker reports waiting within the allowed interval"
    else:
        state, reason = "active", "live signals healthy"
    if state == "dead" and last_exit_code is not None:
        reason += f" (last exit {last_exit_code})"
    return Report(
        name,
        state,
        reason,
        process_alive,
        heartbeat.state if heartbeat else None,
        age,
        tcp_ok,
        http_ok,
        last_exit_code,
        heartbeat.detail if heartbeat else None,
    )


def inspect_service(
    service: ServiceConfig,
    *,
    managed: PidRecord | None = None,
    last_exit_code: int | None = None,
    exited_at: float | None = None,
    now: float | None = None,
) -> Report:
    """Collect evidence without creating state or modifying the worker."""
    record = managed
    pid_error = heartbeat_error = None
    alive: bool | None = True if managed else None
    if record is None and service.pid_file is not None:
        try:
            record = read_pid_file(service.pid_file)
            alive = pid_is_alive(record.pid, record.session_id)
        except FileNotFoundError:
            if not service.command or not (
                service.heartbeat_file or service.tcp_port or service.health_url
            ):
                pid_error = "PID file missing"
        except (OSError, ValueError, OverflowError):
            pid_error = "PID file unreadable or invalid"

    heartbeat = None
    if service.heartbeat_file is not None:
        try:
            heartbeat = read_heartbeat(service.heartbeat_file)
            if record and not record.matches(heartbeat):
                heartbeat_error = "heartbeat belongs to another process or run"
        except FileNotFoundError:
            heartbeat_error = "heartbeat missing"
        except (OSError, ValueError, OverflowError):
            heartbeat_error = "heartbeat unreadable or invalid"

    if (
        exited_at is not None
        and alive is None
        and (heartbeat is None or heartbeat.timestamp <= exited_at or service.command)
    ):
        alive, pid_error = False, "last managed process exited"
    timeout = service.liveness.probe_timeout
    return classify(
        service.name,
        process_alive=alive,
        pid_error=pid_error,
        heartbeat=heartbeat,
        heartbeat_error=heartbeat_error,
        tcp_ok=check_tcp(service.tcp_host, service.tcp_port, timeout)
        if service.tcp_port
        else None,
        http_ok=check_http(service.health_url, timeout) if service.health_url else None,
        last_exit_code=last_exit_code,
        now=now,
        policy=service.liveness,
    )
