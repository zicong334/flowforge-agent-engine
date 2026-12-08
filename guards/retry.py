"""Exponential backoff + per-action circuit breaker.

Only retryable errors (timeout / HTTP 429 / HTTP 500) are retried. Parameter
errors, authentication failures and business rule violations short-circuit
immediately, because retrying them cannot change the outcome.
"""
from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, Optional

from engine.errors import ActionError, CircuitOpenError


@dataclass
class RetryPolicy:
    max_attempts: int = 3
    base_delay: float = 0.05
    multiplier: float = 2.0
    max_delay: float = 2.0
    jitter: float = 0.0

    def delay_for(self, attempt: int) -> float:
        delay = self.base_delay * (self.multiplier ** max(0, attempt - 1))
        delay = min(delay, self.max_delay)
        if self.jitter:
            delay += random.uniform(0, self.jitter)
        return delay


@dataclass
class CircuitBreakerConfig:
    threshold: int = 3
    cooldown_s: float = 5.0


class CircuitBreaker:
    """Consecutive-failure circuit breaker, keyed per action name."""

    def __init__(
        self,
        config: Optional[CircuitBreakerConfig] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.config = config or CircuitBreakerConfig()
        self._clock = clock
        self._failures: Dict[str, int] = {}
        self._opened_at: Dict[str, float] = {}
        self._probing: Dict[str, bool] = {}

    def state(self, key: str) -> str:
        if key in self._opened_at:
            if self._clock() - self._opened_at[key] >= self.config.cooldown_s:
                return "half_open"
            return "open"
        return "closed"

    def allow(self, key: str) -> bool:
        """Gate one call; a half open circuit only lets a single probe through."""
        state = self.state(key)
        if state == "open":
            return False
        if state == "half_open":
            if self._probing.get(key):
                # the cooldown is over but the probe has not reported back yet:
                # do not let the whole waiting crowd through at once
                return False
            self._probing[key] = True
            return True
        return True

    def record_success(self, key: str) -> None:
        self._failures.pop(key, None)
        self._opened_at.pop(key, None)
        self._probing.pop(key, None)

    def record_failure(self, key: str) -> None:
        self._probing.pop(key, None)
        count = self._failures.get(key, 0) + 1
        self._failures[key] = count
        if count >= self.config.threshold:
            self._opened_at[key] = self._clock()

    def failure_count(self, key: str) -> int:
        return self._failures.get(key, 0)

    def snapshot(self) -> Dict[str, Any]:
        keys = set(self._failures) | set(self._opened_at)
        return {
            key: {"state": self.state(key), "failures": self._failures.get(key, 0)}
            for key in keys
        }


async def execute_with_retry(
    fn: Callable[[int], Awaitable[Any]],
    *,
    policy: Optional[RetryPolicy] = None,
    breaker: Optional[CircuitBreaker] = None,
    key: Optional[str] = None,
    on_retry: Optional[Callable[[int, BaseException, float], Awaitable[None]]] = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> Any:
    """Run fn(attempt) with exponential backoff and circuit breaking."""
    policy = policy or RetryPolicy()
    attempt = 0
    while attempt < policy.max_attempts:
        if breaker is not None and key is not None and not breaker.allow(key):
            raise CircuitOpenError(
                f"circuit breaker is open for action {key!r}", action=key
            )
        attempt += 1
        try:
            result = await fn(attempt)
        except ActionError as exc:
            if not exc.retryable:
                # a parameter / auth / business rule error is a caller problem, not
                # an infrastructure outage: it must never trip or pollute the breaker
                raise
            if breaker is not None and key is not None:
                breaker.record_failure(key)
            if attempt >= policy.max_attempts:
                raise
            delay = policy.delay_for(attempt)
            if on_retry is not None:
                await on_retry(attempt, exc, delay)
            await sleep(delay)
            continue
        except Exception:
            if breaker is not None and key is not None:
                breaker.record_failure(key)
            raise
        if breaker is not None and key is not None:
            breaker.record_success(key)
        return result
    raise ActionError("action exhausted its retry budget without a result")
