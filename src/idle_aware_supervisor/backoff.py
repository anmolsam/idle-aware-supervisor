"""Pure restart policy. The ledger supplies the durable history."""

from __future__ import annotations

import math
import random
from collections.abc import Sequence
from dataclasses import dataclass


def check_seconds(name: str, value: float, *, positive: bool = False) -> None:
    if (
        type(value) not in (int, float)
        or not math.isfinite(value)
        or value < 0
        or (positive and value == 0)
    ):
        qualifier = "positive" if positive else "non-negative"
        raise ValueError(f"{name} must be a finite {qualifier} number")


@dataclass(frozen=True)
class RestartDecision:
    allowed: bool
    retry_at: float | None = None
    alert: bool = False


@dataclass(frozen=True)
class BackoffPolicy:
    base_delay: float = 1.0
    multiplier: float = 2.0
    max_delay: float = 60.0
    jitter: float = 0.0
    max_restarts: int = 5
    window: float = 60.0
    alert_cooldown: float = 60.0
    reset_after: float = 300.0

    def __post_init__(self) -> None:
        for key in ("base_delay", "multiplier", "max_delay", "jitter", "reset_after"):
            check_seconds(key, getattr(self, key))
        check_seconds("window", self.window, positive=True)
        check_seconds("alert_cooldown", self.alert_cooldown, positive=True)
        if self.multiplier < 1:
            raise ValueError("multiplier must be at least 1")
        if self.jitter > 1:
            raise ValueError("jitter must be between 0 and 1")
        if type(self.max_restarts) is not int or self.max_restarts < 0:
            raise ValueError("max_restarts must be a non-negative integer")

    def delay(self, failures: int, rng: random.Random | None = None) -> float:
        if failures < 1 or self.base_delay == 0:
            return 0.0
        try:
            delay = self.base_delay * float(self.multiplier) ** (failures - 1)
        except OverflowError:
            delay = self.max_delay
        delay = min(delay, self.max_delay)
        if self.jitter:
            uniform = random.uniform if rng is None else rng.uniform
            delay *= uniform(1 - self.jitter, 1 + self.jitter)
        return min(self.max_delay, delay)

    def decide(
        self,
        now: float,
        next_restart_at: float,
        restarts: Sequence[float],
        last_alert_at: float | None,
    ) -> RestartDecision:
        recent = sorted(t for t in restarts if t > now - self.window)
        if len(recent) >= self.max_restarts:
            due = (
                max(next_restart_at, recent[-self.max_restarts] + self.window)
                if self.max_restarts
                else None
            )
            alert = last_alert_at is None or now - last_alert_at >= self.alert_cooldown
            return RestartDecision(False, due, alert)
        if now < next_restart_at:
            return RestartDecision(False, next_restart_at)
        return RestartDecision(True)
