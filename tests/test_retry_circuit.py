"""Retry policy and circuit breaker semantics."""
from __future__ import annotations

import asyncio

import pytest

from engine.errors import (
    ActionServerError,
    BusinessRuleError,
    CircuitOpenError,
    InvalidParameterError,
    RateLimitError,
)
from guards.retry import CircuitBreaker, CircuitBreakerConfig, RetryPolicy, execute_with_retry


async def test_transient_error_is_retried_until_success():
    attempts = {"count": 0}

    async def flaky(attempt: int):
        attempts["count"] += 1
        if attempt < 3:
            raise ActionServerError("boom")
        return "ok"

    result = await execute_with_retry(
        flaky, policy=RetryPolicy(max_attempts=3, base_delay=0.001), sleep=_no_sleep
    )
    assert result == "ok"
    assert attempts["count"] == 3


async def test_non_retryable_error_fails_immediately():
    attempts = {"count": 0}

    async def broken(attempt: int):
        attempts["count"] += 1
        raise InvalidParameterError("bad params")

    with pytest.raises(InvalidParameterError):
        await execute_with_retry(
            broken, policy=RetryPolicy(max_attempts=5, base_delay=0.001), sleep=_no_sleep
        )
    assert attempts["count"] == 1


async def test_rate_limit_is_retried():
    attempts = {"count": 0}

    async def limited(attempt: int):
        attempts["count"] += 1
        if attempt < 2:
            raise RateLimitError("429")
        return "ok"

    result = await execute_with_retry(
        limited, policy=RetryPolicy(max_attempts=3, base_delay=0.001), sleep=_no_sleep
    )
    assert result == "ok"
    assert attempts["count"] == 2


async def test_retry_budget_is_exhausted():
    async def always_fail(attempt: int):
        raise ActionServerError("boom")

    with pytest.raises(ActionServerError):
        await execute_with_retry(
            always_fail, policy=RetryPolicy(max_attempts=2, base_delay=0.001), sleep=_no_sleep
        )


async def test_circuit_breaker_opens_and_fails_fast():
    breaker = CircuitBreaker(CircuitBreakerConfig(threshold=3, cooldown_s=60))

    async def always_fail(attempt: int):
        raise ActionServerError("boom")

    with pytest.raises(ActionServerError):
        await execute_with_retry(
            always_fail,
            policy=RetryPolicy(max_attempts=3, base_delay=0.001),
            breaker=breaker,
            key="create_change_ticket",
            sleep=_no_sleep,
        )
    assert breaker.state("create_change_ticket") == "open"

    calls = {"count": 0}

    async def counted(attempt: int):
        calls["count"] += 1
        return "ok"

    with pytest.raises(CircuitOpenError):
        await execute_with_retry(
            counted, policy=RetryPolicy(max_attempts=3), breaker=breaker, key="create_change_ticket"
        )
    assert calls["count"] == 0, "an open circuit must not reach the action"


def test_breaker_recovers_after_the_cooldown():
    clock = {"now": 0.0}
    breaker = CircuitBreaker(CircuitBreakerConfig(threshold=1, cooldown_s=10), clock=lambda: clock["now"])
    breaker.record_failure("x")
    assert breaker.state("x") == "open"
    clock["now"] = 11.0
    assert breaker.state("x") == "half_open"
    breaker.record_success("x")
    assert breaker.state("x") == "closed"


def test_business_error_is_not_retried():
    assert BusinessRuleError("x").retryable is False
    assert ActionServerError("x").retryable is True
    assert RateLimitError("x").retryable is True
    assert InvalidParameterError("x").retryable is False


async def _no_sleep(delay: float) -> None:
    await asyncio.sleep(0)
