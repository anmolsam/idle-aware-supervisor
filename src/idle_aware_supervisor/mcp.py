"""Read-only MCP tools over newline-delimited JSON-RPC 2.0."""

from __future__ import annotations

import json
import sqlite3
import sys
from dataclasses import asdict
from pathlib import Path
from typing import Any, TextIO

from . import __version__
from .budget import calculate_budget, estimate_prompt_tokens
from .config import load_config
from .ledger import read_status
from .supervisor import check_services

Object = dict[str, Any]
_PROTOCOLS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
_PATH = {"type": "string", "minLength": 1, "description": "JSON or TOML configuration path"}
_COUNT = {"type": "integer", "minimum": 0}


def _tool(
    name: str, description: str, properties: Object, required: list[str], **rules: object
) -> Object:
    return {
        "name": name,
        "description": description,
        "annotations": {"readOnlyHint": True},
        "inputSchema": {
            "type": "object",
            "properties": properties,
            "required": required,
            "additionalProperties": False,
            **rules,
        },
    }


TOOLS = [
    _tool(
        "supervisor_check",
        "Classify each service now.",
        {"config_path": _PATH},
        ["config_path"],
    ),
    _tool(
        "supervisor_status",
        "Read persisted service health.",
        {"config_path": _PATH},
        ["config_path"],
    ),
    _tool(
        "liveness_explain",
        "Explain the current signals and decision for one service.",
        {"config_path": _PATH, "service": {"type": "string", "minLength": 1}},
        ["config_path", "service"],
    ),
    _tool(
        "output_budget",
        "Calculate total, thinking and visible tokens within a context window.",
        {
            "context_window": {"type": "integer", "minimum": 1},
            "prompt_tokens": _COUNT,
            "prompt": {"type": "string"},
            "margin": _COUNT,
            "thinking_budget": _COUNT,
            "min_output": _COUNT,
        },
        ["context_window"],
        oneOf=[{"required": ["prompt_tokens"]}, {"required": ["prompt"]}],
    ),
]


class _RpcError(Exception):
    def __init__(self, code: int, message: str):
        super().__init__(message)
        self.code = code


def _validate(name: object, arguments: object) -> Object:
    tool = next((item for item in TOOLS if item["name"] == name), None)
    if tool is None:
        raise _RpcError(-32602, "Unknown tool")
    if not isinstance(arguments, dict):
        raise _RpcError(-32602, "arguments must be an object")
    schema = tool["inputSchema"]
    for key in schema["required"]:
        if key not in arguments:
            raise _RpcError(-32602, f"Missing {key}")
    for key, value in arguments.items():
        field = schema["properties"].get(key)
        if field is None:
            raise _RpcError(-32602, f"Unknown argument {key}")
        if field["type"] == "integer":
            if type(value) is not int or value < field["minimum"]:
                raise _RpcError(-32602, f"Invalid integer for {key}")
        elif not isinstance(value, str) or len(value) < field.get("minLength", 0):
            raise _RpcError(-32602, f"Invalid string for {key}")
    if name == "output_budget" and ("prompt_tokens" in arguments) == ("prompt" in arguments):
        raise _RpcError(-32602, "Provide exactly one of prompt or prompt_tokens")
    return arguments


def _call(name: object, args: Object) -> Object:
    if name == "output_budget":
        prompt = (
            args["prompt_tokens"]
            if "prompt_tokens" in args
            else estimate_prompt_tokens(args["prompt"])
        )
        return asdict(
            calculate_budget(
                args["context_window"],
                prompt,
                args.get("margin", 0),
                args.get("min_output", 1),
                args.get("thinking_budget"),
            )
        )
    config = load_config(Path(args["config_path"]))
    if name == "supervisor_status":
        return {"services": [asdict(row) for row in read_status(config.database).values()]}
    if name == "liveness_explain":
        report = check_services(config, args["service"])[0]
        service = next(item for item in config.services if item.name == report.name)
        return {**asdict(report), "liveness": asdict(service.liveness)}
    return {"services": [asdict(report) for report in check_services(config)]}


def _dispatch(method: str, params: Object) -> Object:
    if method == "initialize":
        version = params.get("protocolVersion")
        return {
            "protocolVersion": version if version in _PROTOCOLS else _PROTOCOLS[0],
            "serverInfo": {"name": "idle-aware-supervisor", "version": __version__},
            "capabilities": {"tools": {"listChanged": False}},
        }
    if method == "ping":
        return {}
    if method == "tools/list":
        return {"tools": TOOLS}
    if method == "tools/call":
        name = params.get("name")
        args = _validate(name, params.get("arguments", {}))
        try:
            result = _call(name, args)
        except (OSError, ValueError, OverflowError, sqlite3.Error) as exc:
            return {"content": [{"type": "text", "text": str(exc)}], "isError": True}
        return {
            "content": [{"type": "text", "text": json.dumps(result, allow_nan=False)}],
            "structuredContent": result,
            "isError": False,
        }
    raise _RpcError(-32601, "Method not found")


def _invalid_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON constant {value}")


def handle_message(line: str) -> Object | None:
    request_id = None
    try:
        try:
            request = json.loads(line, parse_constant=_invalid_constant)
        except (ValueError, RecursionError) as exc:
            raise _RpcError(-32700, "Parse error") from exc
        if (
            not isinstance(request, dict)
            or request.get("jsonrpc") != "2.0"
            or not isinstance(request.get("method"), str)
            or ("id" in request and type(request["id"]) not in (int, str, type(None)))
        ):
            raise _RpcError(-32600, "Invalid Request")
        request_id = request.get("id")
        if "id" not in request:
            return None
        params = request.get("params", {})
        if not isinstance(params, dict):
            raise _RpcError(-32602, "params must be an object")
        result = _dispatch(request["method"], params)
        return {"jsonrpc": "2.0", "id": request_id, "result": result}
    except _RpcError as exc:
        error = {"code": exc.code, "message": str(exc)}
    except Exception:
        error = {"code": -32603, "message": "Internal error"}
    return {"jsonrpc": "2.0", "id": request_id, "error": error}


def serve(stdin: TextIO | None = None, stdout: TextIO | None = None) -> None:
    source = sys.stdin if stdin is None else stdin
    target = sys.stdout if stdout is None else stdout
    for line in source:
        response = handle_message(line)
        if response is not None:
            print(json.dumps(response, allow_nan=False), file=target, flush=True)
