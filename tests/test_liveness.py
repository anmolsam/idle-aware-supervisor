from __future__ import annotations

import json
import os
import socket
import threading
from collections.abc import Iterator
from contextlib import ExitStack
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from idle_aware_supervisor.config import ServiceConfig
from idle_aware_supervisor.liveness import (
    Heartbeat,
    LivenessPolicy,
    check_http,
    check_tcp,
    classify,
    inspect_service,
    pid_is_alive,
    read_heartbeat,
    read_pid_file,
)

POLICY = LivenessPolicy(heartbeat_interval=5, idle_grace=80, stale_timeout=20)


@pytest.mark.parametrize(
    ("kind", "age", "expected"),
    [
        ("working", 0, "active"),
        ("working", 5, "active"),
        ("working", 5.1, "degraded"),
        ("working", 20, "degraded"),
        ("working", 20.1, "dead"),
        ("idle", 0, "idle_wait"),
        ("waiting", 1, "idle_wait"),
        ("waiting", 21, "idle_wait"),
        ("idle", 85, "idle_wait"),
        ("idle", 85.1, "dead"),
        ("working", -1, "dead"),
    ],
)
def test_heartbeat_thresholds(kind: str, age: float, expected: str) -> None:
    report = classify("worker-a", heartbeat=Heartbeat(100 - age, kind), now=100, policy=POLICY)
    assert report.state == expected
    assert report.heartbeat_age == pytest.approx(age)


@pytest.mark.parametrize("age", [1, 95])
def test_exited_process_wins_over_heartbeat(age: int) -> None:
    report = classify(
        "worker-a",
        process_alive=False,
        heartbeat=Heartbeat(100 - age, "waiting"),
        last_exit_code=7,
        tcp_ok=True,
        now=100,
        policy=POLICY,
    )
    assert report.state == "dead"
    assert report.last_exit_code == 7
    assert "7" in report.reason


def test_bad_probes_and_stale_workers_are_degraded() -> None:
    assert classify("a", process_alive=True, tcp_ok=False).state == "degraded"
    assert classify("a", process_alive=True, http_ok=False).state == "degraded"
    assert classify("a", tcp_ok=True, http_ok=False).state == "degraded"
    assert classify("a", tcp_ok=False, http_ok=False).state == "dead"
    assert classify("a", http_ok=True).state == "active"
    assert classify("a", process_alive=True, last_exit_code=1).state == "active"
    assert classify("a", last_exit_code=1).state == "dead"
    assert (
        classify("a", process_alive=True, heartbeat=Heartbeat(1, "working"), now=100).state
        == "degraded"
    )
    assert (
        classify("a", http_ok=False, heartbeat=Heartbeat(99, "working"), now=100).state
        == "degraded"
    )


def test_advisory_checks_are_configurable() -> None:
    policy = LivenessPolicy(degrade_on_late=False, degrade_on_probe_failure=False)
    assert (
        classify("a", heartbeat=Heartbeat(70, "working"), now=100, policy=policy).state
        == "active"
    )
    assert classify("a", process_alive=True, tcp_ok=False, policy=policy).state == "active"
    assert classify("a", tcp_ok=False, policy=policy).state == "dead"


def test_heartbeat_content_and_missing_files(tmp_path: Path) -> None:
    path = tmp_path / "heart.json"
    service = ServiceConfig("a", heartbeat_file=path)
    with pytest.raises(FileNotFoundError):
        read_heartbeat(path)
    assert inspect_service(service).state == "dead"
    path.write_text(json.dumps({"timestamp": 100, "state": "waiting", "detail": "queue empty"}))
    os.utime(path, (1, 1))
    report = inspect_service(service, now=101)
    assert report.state == "idle_wait" and report.detail == "queue empty"
    assert inspect_service(service, now=1000).state == "dead"


@pytest.mark.parametrize(
    "raw",
    [
        "{",
        "null",
        "[]",
        "{}",
        '{"timestamp": 1}',
        '{"timestamp": true, "state": "idle"}',
        '{"timestamp": 1, "state": "unknown"}',
        '{"timestamp": "1", "state": "working"}',
        '{"timestamp": NaN, "state": "idle"}',
        '{"timestamp": 1, "state": "idle", "detail": 2}',
        '{"timestamp": -1, "state": "idle"}',
        '{"timestamp": 1, "state": "waiting", "pid": -1}',
        "x" * 65537,
    ],
    ids=lambda value: str(value)[:60],
)
def test_invalid_heartbeats_do_not_break_monitoring(tmp_path: Path, raw: str) -> None:
    path = tmp_path / "heartbeat"
    path.write_text(raw)
    with pytest.raises(ValueError):
        read_heartbeat(path)
    service = ServiceConfig("worker-a", heartbeat_file=path)
    assert inspect_service(service).state == "dead"
    pid_path = tmp_path / "pid"
    pid_path.write_text(str(os.getpid()))
    report = inspect_service(ServiceConfig("worker-a", pid_file=pid_path, heartbeat_file=path))
    assert report.state == "degraded" and "invalid" in report.reason


def test_pid_records_and_run_identity(tmp_path: Path) -> None:
    pid = os.getpid()
    assert pid_is_alive(pid)
    assert not any(pid_is_alive(value) for value in (-10, 0, 2**100))
    path = tmp_path / "pid"
    heart = tmp_path / "heartbeat"
    path.write_text(str(pid) + "\n")
    assert read_pid_file(path).pid == pid
    path.write_text(json.dumps({"pid": pid, "started_at": 99, "run_id": "new"}))
    service = ServiceConfig("worker-a", pid_file=path, heartbeat_file=heart)
    for fields in ({"run_id": "old"}, {"pid": pid + 1}, {"timestamp": 95}):
        heart.write_text(json.dumps({"timestamp": 100, "state": "idle", **fields}))
        report = inspect_service(service, now=101)
        assert report.state == "degraded" and "another" in report.reason
    heart.write_text(
        json.dumps({"timestamp": 100, "state": "idle", "run_id": "new", "pid": pid})
    )
    assert inspect_service(service, now=101).state == "idle_wait"
    if hasattr(os, "getsid"):
        assert not pid_is_alive(pid, os.getsid(pid) + 1)
    for bad in ("no", "0", "-1", "true", "{}", '{"pid": null}', '{"pid": 1.2}'):
        path.write_text(bad)
        with pytest.raises(ValueError):
            read_pid_file(path)


@pytest.mark.skipif(os.name != "posix", reason="uses POSIX signal zero")
def test_signal_zero_permissions_and_missing_pid(monkeypatch: pytest.MonkeyPatch) -> None:
    def probe(pid: int, sig: int) -> None:
        assert sig == 0
        if pid == 1:
            raise PermissionError
        raise ProcessLookupError

    monkeypatch.setattr(os, "kill", probe)
    assert pid_is_alive(1)
    assert not pid_is_alive(2)


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        self.send_response({"/health?brief=1": 204, "/redirect": 302}.get(self.path, 503))
        if self.path == "/redirect":
            self.send_header("Location", "/health?brief=1")
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:
        pass


def _connect_pair(connection: HTTPConnection) -> None:
    # Local socket pairs do not support the TCP_NODELAY option used by HTTPConnection.
    connection.sock = socket.create_connection(
        (connection.host, connection.port), timeout=connection.timeout
    )


def _paired_server(server: HTTPServer, monkeypatch: pytest.MonkeyPatch) -> Iterator[int]:
    """Exercise real HTTP exchanges over socket pairs where loopback binds are denied."""
    threads: list[threading.Thread] = []

    def connect(address: tuple[str, int], timeout: float, *args: object) -> socket.socket:
        assert address == ("127.0.0.1", 8080)
        client, peer = socket.socketpair()
        client.settimeout(timeout)
        thread = threading.Thread(
            target=server.process_request, args=(peer, address), daemon=True
        )
        threads.append(thread)
        thread.start()
        return client

    monkeypatch.setattr(socket, "create_connection", connect)
    monkeypatch.setattr(HTTPConnection, "connect", _connect_pair)
    try:
        yield 8080
    finally:
        for thread in threads:
            thread.join(timeout=1)
            assert not thread.is_alive()


@pytest.fixture
def local_port(monkeypatch: pytest.MonkeyPatch) -> Iterator[int]:
    with HTTPServer(("127.0.0.1", 0), _Handler, bind_and_activate=False) as server:
        try:
            server.server_bind()
            server.server_activate()
        except PermissionError:
            yield from _paired_server(server, monkeypatch)
            return
        thread = threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True)
        thread.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            thread.join(timeout=1)
            assert not thread.is_alive()


def test_tcp_and_http_on_ephemeral_server(local_port: int) -> None:
    url = f"http://127.0.0.1:{local_port}"
    assert check_tcp("127.0.0.1", local_port)
    assert check_http(url + "/health?brief=1")
    assert not check_http(url + "/unhealthy")
    assert not check_http(url + "/redirect")
    assert not check_http("invalid")
    report = inspect_service(ServiceConfig("worker-a", tcp_port=local_port, health_url=url))
    assert report.tcp_ok and report.http_ok is False
    assert report.state == "degraded"


def test_closed_port_and_unresponsive_endpoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pid_path = tmp_path / "worker-a.pid"
    pid_path.write_text(str(os.getpid()))
    with socket.socket() as sock, ExitStack() as stack:
        paired = False
        try:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        except PermissionError:
            port = 8080
            paired = True
            listening = False

            def connect(
                address: tuple[str, int], timeout: float, *args: object
            ) -> socket.socket:
                if not listening:
                    raise ConnectionRefusedError
                client, peer = socket.socketpair()
                stack.enter_context(peer)
                client.settimeout(timeout)
                return client

            monkeypatch.setattr(socket, "create_connection", connect)
            monkeypatch.setattr(HTTPConnection, "connect", _connect_pair)
        assert not check_tcp("127.0.0.1", port, 0.2)
        service = ServiceConfig("a", pid_file=pid_path, tcp_port=port)
        assert inspect_service(service).state == "degraded"
        if paired:
            listening = True
        else:
            sock.listen(1)
        assert not check_http(f"http://127.0.0.1:{port}/health", timeout=0.03)


def test_pid_reuse_with_fractional_start_time(tmp_path: Path) -> None:
    pid = tmp_path / "worker-a.pid"
    heart = tmp_path / "worker-a.json"
    service = ServiceConfig("worker-a", pid_file=pid, heartbeat_file=heart)
    pid.write_text(json.dumps({"pid": os.getpid(), "started_at": 100.6}))
    heart.write_text(json.dumps({"timestamp": 100.5, "state": "waiting"}))
    assert inspect_service(service, now=101).state == "degraded"
    heart.write_text(json.dumps({"timestamp": 100, "state": "waiting"}))
    assert inspect_service(service, now=101).state == "idle_wait"
