"""Command line entry points."""

from __future__ import annotations

import argparse
import json
import signal
import sqlite3
import sys
import threading
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, replace
from pathlib import Path
from types import FrameType

from . import __version__, mcp
from .backoff import check_seconds
from .budget import calculate_budget, estimate_prompt_tokens
from .config import DEFAULT_CONFIG, DEFAULT_STATE, Config, load_config, write_sample
from .ledger import read_status
from .liveness import Report
from .supervisor import Supervisor, check_services


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="idle-supervisor", description="Monitor quiet workers."
    )
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="action", required=True)
    for action, help_text in (
        ("init", "write a sample JSON config and create its state directory"),
        ("check", "classify all services once"),
        ("watch", "print initial states and subsequent changes"),
        ("run", "start and supervise child processes"),
        ("status", "read the health ledger"),
    ):
        sub = commands.add_parser(action, help=help_text)
        sub.add_argument(
            "-c", "--config", type=Path, default=DEFAULT_CONFIG, help="default: supervisor.json"
        )
        if action in ("check", "watch", "status"):
            sub.add_argument("--json", action="store_true")
        if action in ("watch", "run"):
            sub.add_argument(
                "--interval", type=float, help="override polling interval in seconds"
            )
        if action == "init":
            sub.add_argument("--state-dir", default=DEFAULT_STATE)
        if action == "watch":
            sub.add_argument("--iterations", type=int, help="stop after this many observations")
        if action == "run":
            limit = sub.add_mutually_exclusive_group()
            limit.add_argument(
                "--once", action="store_true", help="run for one polling interval"
            )
            limit.add_argument("--duration", type=float, help="stop after this many seconds")
    budget = commands.add_parser("budget", help="calculate a safe output token limit")
    budget.add_argument("--context-window", required=True, type=int)
    source = budget.add_mutually_exclusive_group(required=True)
    source.add_argument("--prompt-tokens", type=int)
    source.add_argument("--prompt")
    source.add_argument("--prompt-file", type=Path)
    budget.add_argument("--margin", type=int, default=0)
    budget.add_argument("--thinking-budget", type=int)
    budget.add_argument("--min-output", type=int, default=1)
    budget.add_argument("--json", action="store_true")
    commands.add_parser("mcp", help="start the read-only JSON-RPC stdio server")
    return parser


def _budget(args: argparse.Namespace) -> None:
    tokens = args.prompt_tokens
    if tokens is None:
        prompt = (
            args.prompt
            if args.prompt_file is None
            else args.prompt_file.read_text(encoding="utf-8")
        )
        tokens = estimate_prompt_tokens(prompt)
    result = asdict(
        calculate_budget(
            args.context_window, tokens, args.margin, args.min_output, args.thinking_budget
        )
    )
    if args.json:
        print(json.dumps(result))
    else:
        for key, value in result.items():
            print(f"{key}={value}")


@contextmanager
def _on_stop(callback: Callable[[], None]) -> Iterator[None]:
    def stop(signum: int, frame: FrameType | None) -> None:
        callback()

    previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        yield
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def _display(reports: list[Report], as_json: bool) -> None:
    if as_json:
        print(json.dumps({"services": [asdict(report) for report in reports]}), flush=True)
    else:
        for report in reports:
            print(f"{report.name} {report.state} ({report.reason})", flush=True)


def _watch(config: Config, iterations: int | None, as_json: bool) -> None:
    if iterations is not None and iterations < 1:
        raise ValueError("iterations must be positive")
    previous: dict[str, str] = {}
    stop = threading.Event()
    with _on_stop(stop.set):
        while not stop.is_set():
            reports = check_services(config)
            changed = [
                report for report in reports if previous.get(report.name) != report.state
            ]
            if changed:
                _display(changed, as_json)
            previous = {report.name: report.state for report in reports}
            if iterations is not None:
                iterations -= 1
                if iterations == 0:
                    break
            stop.wait(config.interval)


def _execute(args: argparse.Namespace) -> int:
    if args.action == "mcp":
        mcp.serve()
    elif args.action == "budget":
        _budget(args)
    elif args.action == "init":
        write_sample(args.config, args.state_dir)
        print(f"Created {args.config}")
    else:
        config = load_config(args.config)
        if getattr(args, "interval", None) is not None:
            check_seconds("interval", args.interval, positive=True)
            config = replace(config, interval=args.interval)
        if args.action == "check":
            reports = check_services(config)
            _display(reports, args.json)
            return int(any(r.state in ("dead", "degraded") for r in reports))
        if args.action == "watch":
            _watch(config, args.iterations, args.json)
        if args.action == "run":
            supervisor = Supervisor(config, emit=lambda message: print(message, flush=True))
            with _on_stop(supervisor.request_stop):
                supervisor.run(once=args.once, duration=args.duration)
        if args.action == "status":
            history = read_status(config.database)
            if args.json:
                print(json.dumps({"services": [asdict(row) for row in history.values()]}))
            elif not history:
                print("No recorded services.")
            else:
                for row in history.values():
                    print(
                        f"{row.name} {row.state} exit={row.last_exit_code} "
                        f"failures={row.consecutive_failures} restarts={row.restart_count} "
                        f"({row.reason})"
                    )
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        return _execute(args)
    except (OSError, ValueError, OverflowError, sqlite3.Error) as exc:
        print(f"idle-supervisor: {exc}", file=sys.stderr)
        return 2
