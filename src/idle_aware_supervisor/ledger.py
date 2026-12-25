"""Durable service health and rolling restart limits."""

from __future__ import annotations

import random
import re
import sqlite3
import time
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import TypeVar

from .backoff import BackoffPolicy, RestartDecision
from .liveness import State

_T = TypeVar("_T")
_DEFAULT_BACKOFF = BackoffPolicy()

_SCHEMA = """
CREATE TABLE IF NOT EXISTS health (
    name TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    reason TEXT NOT NULL,
    last_exit_code INTEGER,
    run_duration REAL,
    error_snippet TEXT NOT NULL DEFAULT '',
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    restart_count INTEGER NOT NULL DEFAULT 0,
    last_restart_at REAL,
    last_started_at REAL,
    last_exit_at REAL,
    next_restart_at REAL,
    last_alert_at REAL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS restarts (name TEXT NOT NULL, at REAL NOT NULL);
CREATE INDEX IF NOT EXISTS restarts_by_service ON restarts(name, at);
"""


@dataclass(frozen=True)
class Health:
    name: str
    state: State
    reason: str
    last_exit_code: int | None
    run_duration: float | None
    error_snippet: str
    consecutive_failures: int
    restart_count: int
    last_restart_at: float | None
    last_started_at: float | None
    last_exit_at: float | None
    next_restart_at: float | None
    last_alert_at: float | None
    updated_at: float


def sanitize_error(text: str) -> str:
    """Keep a bounded printable tail and redact common credentials before persistence."""
    text = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", text[-16384:])
    text = "".join(ch if ch.isprintable() else " " for ch in text)
    text = re.sub(r"(?i)(://)[^/\s@]+@", r"\1[redacted]@", text)
    text = re.sub(r"(?i)\b(bearer|basic)\s+\S+", r"\1 [redacted]", text)
    text = re.sub(
        r"""(?ix)(\b(?:password|passwd|secret|(?:access[_-]?)?token|api[_-]?key|authorization)
            ["']?\s*[:=]\s*)("[^"]*"|'[^']*'|[^\s&,;]+)""",
        r"\1[redacted]",
        text,
    )
    return " ".join(text.split())[-512:]


def _retry(operation: Callable[[], _T], retries: int) -> _T:
    for attempt in range(retries + 1):
        try:
            return operation()
        except sqlite3.OperationalError as exc:
            if attempt >= retries or not any(s in str(exc).lower() for s in ("busy", "locked")):
                raise
            time.sleep(min(0.01 * 2**attempt, 0.2))
    raise ValueError("retries must be non-negative")


def _rows(db: sqlite3.Connection) -> dict[str, Health]:
    return {
        row["name"]: Health(**dict(row))
        for row in db.execute("SELECT * FROM health ORDER BY name")
    }


def read_status(path: Path) -> dict[str, Health]:
    """Read a snapshot without opening a writer or creating a missing database."""
    if not path.is_file():
        return {}
    wal = path.with_name(path.name + "-wal")
    shm = path.with_name(path.name + "-shm")
    # A normal read-only WAL connection can create sidecars even on a quiet database.
    if wal.exists() and not shm.exists() and wal.stat().st_size:
        raise sqlite3.OperationalError("ledger needs WAL recovery by a writer")
    flags = "mode=ro" if shm.exists() and wal.exists() else "mode=ro&immutable=1"
    uri = f"{path.resolve().as_uri()}?{flags}"
    with closing(sqlite3.connect(uri, uri=True, timeout=0.25)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        return _retry(lambda: _rows(db), 3)


class HealthLedger:
    def __init__(self, path: Path, *, busy_timeout: int = 250, retries: int = 3) -> None:
        if busy_timeout < 0 or retries < 0:
            raise ValueError("busy_timeout and retries must be non-negative")
        path.parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(path, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        self._retries = retries
        try:
            self._db.execute(f"PRAGMA busy_timeout={int(busy_timeout)}")
            _retry(self._initialize, retries)
        except BaseException:
            self.close()
            raise

    def _initialize(self) -> None:
        mode = self._db.execute("PRAGMA journal_mode=WAL").fetchone()[0]
        if mode != "wal":
            raise sqlite3.OperationalError("ledger requires WAL support")
        self._db.executescript(_SCHEMA)

    def __enter__(self) -> HealthLedger:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        self._db.close()

    def snapshot(self) -> dict[str, Health]:
        return _retry(lambda: _rows(self._db), self._retries)

    def _write(self, operation: Callable[[], _T]) -> _T:
        def transaction() -> _T:
            with self._db:
                self._db.execute("BEGIN IMMEDIATE")
                return operation()

        return _retry(transaction, self._retries)

    def _set_state(self, name: str, state: State, reason: str, now: float) -> None:
        self._db.execute(
            """INSERT INTO health(name, state, reason, updated_at) VALUES (?, ?, ?, ?)
            ON CONFLICT(name) DO UPDATE SET state=excluded.state, reason=excluded.reason,
                updated_at=excluded.updated_at""",
            (name, state, reason, now),
        )

    def record_state(self, name: str, state: State, reason: str, *, now: float) -> None:
        self._write(lambda: self._set_state(name, state, reason, now))

    def record_start(self, name: str, *, now: float) -> None:
        def start() -> None:
            self._set_state(name, "active", "process started", now)
            self._db.execute(
                "UPDATE health SET last_started_at=?, next_restart_at=NULL WHERE name=?",
                (now, name),
            )

        self._write(start)

    def record_exit(
        self,
        name: str,
        exit_code: int,
        duration: float,
        stderr: str,
        *,
        now: float,
        policy: BackoffPolicy = _DEFAULT_BACKOFF,
        rng: random.Random | None = None,
        intentional: bool = False,
    ) -> None:
        snippet = sanitize_error(stderr)

        def finish() -> None:
            reason = (
                "stopped by supervisor"
                if intentional
                else f"process exited with code {exit_code}"
            )
            self._set_state(name, "dead", reason, now)
            failures = self._db.execute(
                "SELECT consecutive_failures FROM health WHERE name=?", (name,)
            ).fetchone()[0]
            if exit_code == 0 and duration >= policy.reset_after:
                failures = 0
            elif not intentional:
                failures += 1
            due = None if intentional else now + policy.delay(failures, rng)
            self._db.execute(
                """UPDATE health SET last_exit_code=?, run_duration=?, error_snippet=?,
                    consecutive_failures=?, last_exit_at=?, next_restart_at=? WHERE name=?""",
                (exit_code, duration, snippet, failures, now, due, name),
            )

        self._write(finish)

    def claim_restart(self, name: str, policy: BackoffPolicy, *, now: float) -> RestartDecision:
        """Atomically check the cap, count attempts, and claim any due alert."""

        def claim() -> RestartDecision:
            row = self._db.execute(
                "SELECT next_restart_at, last_alert_at FROM health WHERE name=?", (name,)
            ).fetchone()
            if not row or row["next_restart_at"] is None:
                return RestartDecision(True)
            self._db.execute(
                "DELETE FROM restarts WHERE name=? AND at<=?", (name, now - policy.window)
            )
            history = [
                r[0] for r in self._db.execute("SELECT at FROM restarts WHERE name=?", (name,))
            ]
            decision = policy.decide(now, row["next_restart_at"], history, row["last_alert_at"])
            if decision.allowed:
                self._db.execute("INSERT INTO restarts VALUES (?, ?)", (name, now))
                self._db.execute(
                    """UPDATE health SET restart_count=restart_count+1, last_restart_at=?,
                        updated_at=? WHERE name=?""",
                    (now, now, name),
                )
            elif decision.alert:
                self._db.execute(
                    "UPDATE health SET last_alert_at=?, updated_at=? WHERE name=?",
                    (now, now, name),
                )
            return decision

        return self._write(claim)
