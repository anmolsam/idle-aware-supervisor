"""Context budgeting. All counts except the text estimate are supplied by the caller."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class OutputBudget:
    context_window: int
    prompt_tokens: int
    margin: int
    max_tokens: int
    thinking_tokens: int
    visible_tokens: int


def estimate_prompt_tokens(prompt: str) -> int:
    """Estimate one token per four characters, rounding up. This is not a tokenizer."""
    return (len(prompt) + 3) // 4


def calculate_budget(
    context_window: int,
    prompt_tokens: int,
    margin: int = 0,
    min_output: int = 1,
    thinking_budget: int | None = None,
) -> OutputBudget:
    """Reserve a visible answer before allocating optional reasoning tokens."""
    requested = 0 if thinking_budget is None else thinking_budget
    for name, value in (
        ("context_window", context_window),
        ("prompt_tokens", prompt_tokens),
        ("margin", margin),
        ("min_output", min_output),
        ("thinking_budget", requested),
    ):
        if type(value) is not int or value < 0:
            raise ValueError(f"{name} must be a non-negative integer")
    remaining = context_window - prompt_tokens - margin
    floor = max(1, min_output)
    if remaining < floor:
        raise ValueError(
            f"Prompt too large for context window {context_window} with margin {margin} "
            f"and minimum visible output {floor}. Need {floor - remaining} more tokens."
        )
    thinking = min(requested, remaining - floor)
    return OutputBudget(
        context_window, prompt_tokens, margin, remaining, thinking, remaining - thinking
    )
