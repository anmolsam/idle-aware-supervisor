from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import pytest

from idle_aware_supervisor.ledger import HealthLedger
from idle_aware_supervisor.mcp import handle_message

from .helpers import cli, config_file


def request(number: int, method: str, **params: object) -> str:
    return json.dumps({"jsonrpc": "2.0", "id": number, "method": method, "params": params})


def call(number: int, tool: str, **args: object) -> str:
    return request(number, "tools/call", name=tool, arguments=args)


def test_full_stdio_session_and_no_side_effects(tmp_path: Path) -> None:
    config = config_file(tmp_path, {"name": "worker-a", "heartbeat_file": "heart.json"})
    (tmp_path / "heart.json").write_text(
        json.dumps({"timestamp": time.time(), "state": "waiting", "detail": "waiting for work"})
    )
    ledger_path = tmp_path / ".idle-supervisor" / "health.sqlite"
    with HealthLedger(ledger_path) as store:
        store.record_exit("worker-a", 7, 2.5, "error", now=2.5)
    before = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    messages = [
        request(0, "initialize", protocolVersion="2024-11-05"),
        json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        request(1, "ping"),
        request(2, "tools/list"),
        call(3, "supervisor_check", config_path=config.name),
        call(4, "supervisor_status", config_path=config.name),
        call(5, "liveness_explain", config_path=config.name, service="worker-a"),
        call(
            6,
            "output_budget",
            context_window=100,
            prompt_tokens=40,
            margin=10,
            thinking_budget=20,
        ),
        call(7, "output_budget", context_window=16, prompt="hello"),
        request(8, "not-a-method"),
        call(9, "restart", config_path=config.name),
        "{",
        request(10, "ping"),
    ]
    response = cli(tmp_path, "mcp", stdin="\n".join(messages) + "\n")
    assert not response.stderr
    rows = [json.loads(line) for line in response.stdout.splitlines()]
    assert [row["id"] for row in rows] == [*range(10), None, 10]
    assert all(row["jsonrpc"] == "2.0" for row in rows)
    init = rows[0]["result"]
    assert init["protocolVersion"] == "2024-11-05" and "tools" in init["capabilities"]
    assert rows[1]["result"] == rows[-1]["result"] == {}
    tools = rows[2]["result"]["tools"]
    assert len(tools) == 4
    assert {item["name"] for item in tools} == {
        "supervisor_check",
        "supervisor_status",
        "liveness_explain",
        "output_budget",
    }
    for tool in tools:
        assert tool["inputSchema"]["type"] == "object"
        assert tool["inputSchema"]["additionalProperties"] is False
        assert tool["annotations"]["readOnlyHint"] is True
    data: list[dict[str, Any]] = []
    for row in rows[3:8]:
        result = row["result"]
        assert result["isError"] is False
        assert result["content"][0]["type"] == "text"
        payload = json.loads(result["content"][0]["text"])
        assert payload == result["structuredContent"]
        data.append(payload)
    assert data[0]["services"][0]["state"] == "idle_wait"
    assert data[1]["services"][0]["last_exit_code"] == 7
    assert data[2]["state"] == "idle_wait" and "waiting" in data[2]["reason"]
    assert data[2]["liveness"]["idle_grace"] == 300
    assert data[3]["max_tokens"] == 50 and data[3]["thinking_tokens"] == 20
    assert data[4]["prompt_tokens"] == 2
    assert [row["error"]["code"] for row in rows[8:11]] == [-32601, -32602, -32700]
    assert before == {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}


@pytest.mark.parametrize(
    ("line", "code"),
    [
        ("invalid", -32700),
        ("[]", -32600),
        ("null", -32600),
        ("{}", -32600),
        ('{"jsonrpc":"2.0","method":"ping","id":true}', -32600),
        ('{"jsonrpc":"2.0","method":"ping","id":1,"params":[]}', -32602),
        ('{"jsonrpc":"2.0","method":"ping","id":NaN}', -32700),
        (request(1, "anything"), -32601),
        (request(1, "tools/call"), -32602),
        (request(1, "tools/call", name="output_budget", arguments=1), -32602),
        (call(1, "supervisor_check"), -32602),
        (call(1, "supervisor_status", config_path=1), -32602),
        (call(1, "liveness_explain", config_path="a"), -32602),
        (call(1, "output_budget", context_window=10, prompt_tokens=-2), -32602),
        (call(1, "output_budget", context_window=True, prompt_tokens=2), -32602),
        (call(1, "output_budget", context_window=10, prompt_tokens=2, prompt="a"), -32602),
        (call(1, "output_budget", context_window=10), -32602),
        (call(1, "output_budget", context_window=10, prompt_file="config.json"), -32602),
    ],
)
def test_protocol_errors(line: str, code: int) -> None:
    reply = handle_message(line)
    assert reply is not None and reply["error"]["code"] == code


def test_tool_errors_and_notifications(tmp_path: Path) -> None:
    config = config_file(tmp_path, {"name": "a", "command": ["./never-execute"]})
    for line in (
        call(1, "supervisor_check", config_path=str(tmp_path / "missing")),
        call(2, "liveness_explain", config_path=str(config), service="unknown"),
        call(3, "output_budget", context_window=10, prompt_tokens=10),
    ):
        reply = handle_message(line)
        assert reply is not None and reply["result"]["isError"]
        assert reply["result"]["content"][0]["text"]
    assert handle_message('{"jsonrpc":"2.0","method":"ping"}') is None
    for tool in ("supervisor_status", "supervisor_check"):
        result = handle_message(call(4, tool, config_path=str(config)))
        assert result and not result["result"]["isError"]
    assert list(tmp_path.iterdir()) == [config]
