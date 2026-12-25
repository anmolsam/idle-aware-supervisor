from __future__ import annotations

import pytest

from idle_aware_supervisor.budget import calculate_budget, estimate_prompt_tokens


@pytest.mark.parametrize(
    ("characters", "tokens"), [(0, 0), (1, 1), (3, 1), (4, 1), (5, 2), (20, 5)]
)
def test_estimate(characters: int, tokens: int) -> None:
    assert estimate_prompt_tokens("a" * characters) == tokens


def test_budget_shares_the_output_limit() -> None:
    result = calculate_budget(100, 60, margin=10, min_output=12, thinking_budget=22)
    assert result.max_tokens == 30
    assert result.thinking_tokens == 18
    assert result.visible_tokens == 12
    assert calculate_budget(100, 0).visible_tokens == 100
    assert calculate_budget(100, 0, thinking_budget=5).thinking_tokens == 5
    assert calculate_budget(1, 0, min_output=0, thinking_budget=1000).visible_tokens == 1


@pytest.mark.parametrize(
    "args",
    [
        (0, 0, 0, 0, 0),
        (1, 1, 0, 0, 0),
        (10, 20, 0, 1, 0),
        (10, 0, 11, 0, 0),
        (10, 8, 1, 2, 0),
        (10, 5, 5, 0, 0),
    ],
)
def test_insufficient_space(args: tuple[int, int, int, int, int]) -> None:
    with pytest.raises(ValueError, match="Prompt too large"):
        calculate_budget(*args)


@pytest.mark.parametrize("position", range(5))
def test_reject_negative_slots(position: int) -> None:
    values = [100, 50, 5, 5, 5]
    values[position] = -1
    with pytest.raises(ValueError, match="non-negative"):
        calculate_budget(*values)


def test_boolean_is_not_a_count() -> None:
    with pytest.raises(ValueError):
        calculate_budget(100, True)


def test_invariants_for_small_windows() -> None:
    for context in range(1, 18):
        for prompt in range(context):
            for margin in range(context - prompt):
                for requested in (None, 0, 1, 3, 999):
                    b = calculate_budget(context, prompt, margin, thinking_budget=requested)
                    assert b.visible_tokens >= 1
                    assert 0 <= b.thinking_tokens <= (requested or 0)
                    assert b.visible_tokens + b.thinking_tokens == b.max_tokens
                    assert prompt + b.max_tokens + margin == context
