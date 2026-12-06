"""Unit: backoff formula, jitter bounds, cap clamping."""

from __future__ import annotations

import random

from app.services.claiming import compute_backoff_seconds


def test_backoff_formula_jitter_and_cap() -> None:
    rng = random.Random(42)  # noqa: S311 # nosec B311
    base = 2.0
    cap = 300.0
    for attempt in range(1, 11):
        raw = min(cap, base * (2 ** (attempt - 1)))
        for _ in range(100):
            delay = compute_backoff_seconds(attempt, base=base, cap=cap, rng=rng)
            assert 0.5 * raw <= delay <= raw + 1e-9


def test_backoff_respects_custom_cap() -> None:
    rng = random.Random(1)  # noqa: S311 # nosec B311
    # attempt 10 with base 2 would be 2*2^9 = 1024 without cap
    for _ in range(50):
        delay = compute_backoff_seconds(10, base=2.0, cap=5.0, rng=rng)
        assert 2.5 <= delay <= 5.0 + 1e-9


def test_backoff_attempt_floor() -> None:
    rng = random.Random(7)  # noqa: S311 # nosec B311
    # attempt_number < 1 should behave as attempt 1
    delay = compute_backoff_seconds(0, base=2.0, cap=300.0, rng=rng)
    assert 1.0 <= delay <= 2.0 + 1e-9
