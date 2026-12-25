from __future__ import annotations

import random
import sqlite3
import time
from contextlib import closing
from pathlib import Path

import pytest

from idle_aware_supervisor.backoff import BackoffPolicy, RestartDecision
from idle_aware_supervisor.ledger import HealthLedger, read_status, sanitize_error


def test_delay_growth_saturation_and_seeded_jitter() -> None:
    policy = BackoffPolicy(base_delay=2, multiplier=3, max_delay=20)
    assert [policy.delay(i) for i in range(6)] == [0, 2, 6, 18, 20, 20]
    assert policy.delay(10000) == 20
    assert BackoffPolicy(base_delay=0).delay(10000) == 0
    jitter = BackoffPolicy(base_delay=10, jitter=0.5, max_delay=60)
    a, b = random.Random(12), random.Random(12)
    samples = [jitter.delay(1, a) for _ in range(20)]
    assert samples == [jitter.delay(1, b) for _ in range(20)]
    assert 5 <= min(samples) < max(samples) <= 15
    assert all(0 <= jitter.delay(1000, a) <= 60 for _ in range(20))


def test_rolling_cap_edges_and_cooldown() -> None:
    policy = BackoffPolicy(max_restarts=2, window=10, alert_cooldown=4)
    assert policy.decide(6, 8, [2], None) == RestartDecision(False, 8)
    assert policy.decide(8, 8, [2], None).allowed
    assert policy.decide(9, 8, [2, 8], None) == RestartDecision(False, 12, True)
    assert policy.decide(9, 8, [2, 8], 6) == RestartDecision(False, 12, False)
    assert policy.decide(10, 8, [2, 8], 6).alert
    assert policy.decide(12, 8, [2, 8], 10).allowed
    assert BackoffPolicy(max_restarts=0).decide(2, 1, [], None) == RestartDecision(
        False, None, True
    )


def test_persistence_wal_failure_reset_and_read_only_snapshot(tmp_path: Path) -> None:
    db = tmp_path / "state" / "health.sqlite"
    assert not read_status(db)
    assert not db.parent.exists()
    with HealthLedger(db) as store:
        with closing(sqlite3.connect(db)) as connection:
            assert connection.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        store.record_start("a", now=1)
        store.record_state("a", "idle_wait", "queue empty", now=2)
        store.record_start("b", now=2)
        assert read_status(db) == store.snapshot()
        assert read_status(db)["a"].state == "idle_wait"
        store.record_exit("a", 7, 3, "exit\ntoken=hidden", now=4)
        row = store.snapshot()["a"]
        assert row.last_exit_code == 7 and row.run_duration == 3
        assert row.error_snippet == "exit token=[redacted]"
        assert row.consecutive_failures == 1 and row.restart_count == 0
        assert row.next_restart_at == 5 and row.updated_at == 4
        assert row.last_started_at == 1 and row.last_exit_at == 4
        assert row.state == "dead"
    original = set(db.parent.iterdir())
    assert read_status(db)["a"] == row
    assert set(db.parent.iterdir()) == original
    with HealthLedger(db) as store:
        policy = BackoffPolicy(reset_after=10)
        assert not store.claim_restart("a", policy, now=4.99).allowed
        assert store.claim_restart("a", policy, now=5).allowed
        store.record_start("a", now=5)
        store.record_exit("a", 0, 1, "", now=6, policy=policy)
        row = store.snapshot()["a"]
        assert row.consecutive_failures == 2 and row.next_restart_at == 8
        assert row.last_restart_at == 5 and row.restart_count == 1
        store.record_exit("a", 1, 100, "", now=108, policy=policy)
        assert store.snapshot()["a"].consecutive_failures == 3
        store.record_exit("a", 0, 12, "", now=120, policy=policy)
        assert store.snapshot()["a"].consecutive_failures == 0
        assert store.snapshot()["b"].state == "active"
        store.record_exit("b", -15, 5, "", now=120, intentional=True)
        assert store.snapshot()["b"].next_restart_at is None
        assert store.snapshot()["b"].consecutive_failures == 0


def test_restart_and_alert_history_survive_reopen(tmp_path: Path) -> None:
    path = tmp_path / "health.sqlite"
    policy = BackoffPolicy(base_delay=0, max_restarts=1, window=10, alert_cooldown=3)
    with HealthLedger(path) as store:
        assert store.claim_restart("a", policy, now=0).allowed
        store.record_exit("a", 1, 0, "", now=1, policy=policy)
        assert store.claim_restart("a", policy, now=1).allowed
        store.record_start("a", now=1)
        store.record_exit("a", 1, 0, "", now=2, policy=policy)
        assert store.claim_restart("a", policy, now=2).alert
        assert not store.claim_restart("a", policy, now=2.1).alert
    with HealthLedger(path) as store:
        assert not store.claim_restart("a", policy, now=4).alert
        assert store.claim_restart("a", policy, now=5).alert
        assert store.claim_restart("a", policy, now=11).allowed
        row = store.snapshot()["a"]
        assert row.restart_count == 2 and row.last_alert_at == 5


def test_lock_retry_is_bounded_and_recovers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "health.sqlite"
    with (
        HealthLedger(path, busy_timeout=1, retries=2) as store,
        closing(sqlite3.connect(path)) as other,
    ):
        other.execute("BEGIN IMMEDIATE")
        pauses: list[float] = []
        monkeypatch.setattr(time, "sleep", pauses.append)
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            store.record_start("a", now=0)
        assert pauses == [0.01, 0.02] and not store.snapshot()

        def release(delay: float) -> None:
            assert delay == 0.01
            other.rollback()

        monkeypatch.setattr(time, "sleep", release)
        store.record_exit("a", 1, 1, "", now=1)
        assert store.snapshot()["a"].consecutive_failures == 1


def test_sanitize_and_truncate_stderr() -> None:
    snippet = sanitize_error(
        "x" * 20000 + '\x1b[31mERROR\x1b[0m\n\0password="some value" api_key=hidden '
        "Authorization: Bearer private token=other https://user:pass@localhost/path "
        '{"secret": "sensitive"} end'
    )
    assert len(snippet) == 512
    assert snippet.isprintable() and "ERROR" in snippet and snippet.endswith("end")
    for prohibited in ("some value", "hidden", "private", "other", "user:pass", "sensitive"):
        assert prohibited not in snippet
