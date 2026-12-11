"""Tests for CachedProvider, fail-open behavior, idempotency coexistence, and /health."""
from __future__ import annotations

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Dict, Optional

import httpx
import pytest

from api import main as api_main
from engine.cache import CachedProvider
from engine.factory import build_engine, build_provider
from guards.idempotency import IdempotencyGuard
from llm.base import LLMProvider, LLMRaw, LLMUsage
from llm.mock import DeterministicMockProvider


class _FakeRedis:
    def __init__(self) -> None:
        self.store: Dict[str, str] = {}
        self.last_ttl: Optional[int] = None

    def get(self, key: str) -> Optional[str]:
        return self.store.get(key)

    def set(self, key: str, value: str, ex: Optional[int] = None) -> bool:
        self.store[key] = value
        self.last_ttl = ex
        return True


class _CountingProvider(LLMProvider):
    name = "counting-mock"

    def __init__(self, model: str = "m1", temperature: float = 0.0) -> None:
        self.model = model
        self.temperature = temperature
        self.calls = 0
        self._inner = DeterministicMockProvider(latency_ms=0.0)

    async def generate(
        self,
        prompt: str,
        *,
        role: str,
        schema: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> LLMRaw:
        self.calls += 1
        return await self._inner.generate(prompt, role=role, schema=schema, context=context)


class _FailingRedis:
    def get(self, key: str) -> Any:
        raise ConnectionError("redis unreachable")

    def set(self, key: str, value: str, ex: Optional[int] = None) -> Any:
        raise ConnectionError("redis unreachable")


def test_cache_hit_skips_provider_generate() -> None:
    fake_redis = _FakeRedis()
    inner = _CountingProvider()
    cached = CachedProvider(inner, client=fake_redis, ttl=120)

    first = asyncio.run(cached.complete("plan rollout", role="planner", schema="planner_plan"))
    second = asyncio.run(cached.complete("plan rollout", role="planner", schema="planner_plan"))

    assert inner.calls == 1
    assert first.value.model_dump() == second.value.model_dump()
    assert cached.hits == 1
    assert cached.misses == 1
    assert fake_redis.last_ttl == 120


def test_cache_key_isolation_across_model_temperature_and_schema() -> None:
    fake_redis = _FakeRedis()
    p_base = _CountingProvider(model="m1", temperature=0.0)
    c_base = CachedProvider(p_base, client=fake_redis)

    p_model = _CountingProvider(model="m2", temperature=0.0)
    c_model = CachedProvider(p_model, client=fake_redis)

    p_temp = _CountingProvider(model="m1", temperature=0.7)
    c_temp = CachedProvider(p_temp, client=fake_redis)

    asyncio.run(c_base.complete("same prompt", role="planner", schema="planner_plan"))
    asyncio.run(c_model.complete("same prompt", role="planner", schema="planner_plan"))
    asyncio.run(c_temp.complete("same prompt", role="planner", schema="planner_plan"))
    asyncio.run(c_base.complete("same prompt", role="critic", schema="critic_review"))

    assert p_base.calls == 2
    assert p_model.calls == 1
    assert p_temp.calls == 1
    assert len(fake_redis.store) == 4


def test_redis_connection_error_fails_open_and_workflow_succeeds(tmp_path: Path) -> None:
    built = build_engine(str(tmp_path), provider_kind="mock")
    built.runner.provider = CachedProvider(built.provider, client=_FailingRedis(), backend_name="redis")
    wf = built.load_template("standard_change_release")

    result = asyncio.run(built.runner.start(wf, {"env": "staging", "version": "1.0.0"}))
    assert result.status.value == "SUCCEEDED"
    assert built.runner.provider.errors >= 1
    built.store.close()
    built.service.close()


@pytest.mark.concurrency
def test_cache_preserves_idempotency_single_side_effect(tmp_path: Path) -> None:
    built = build_engine(str(tmp_path), provider_kind="mock")
    cached = CachedProvider(built.provider, client=_FakeRedis())
    # Warm cache before concurrent replay
    asyncio.run(cached.complete("replay prompt", role="worker", schema="worker_action_spec"))

    guard = IdempotencyGuard(built.store, wait_timeout=20.0, poll_interval=0.02)
    barrier = threading.Barrier(6)
    side_effects = []
    lock = threading.Lock()

    async def side_effect() -> Dict[str, Any]:
        await asyncio.sleep(0.1)
        with lock:
            side_effects.append(1)
        return {"ticket_id": "CHG-CACHED"}

    def racer() -> Any:
        async def run() -> Any:
            barrier.wait()
            return await guard.run(
                run_id="cached-replay",
                node_id="change",
                action_name="create_change_ticket",
                params={"title": "cached"},
                fn=side_effect,
            )

        return asyncio.run(run())

    with ThreadPoolExecutor(max_workers=6) as pool:
        outcomes = [f.result() for f in [pool.submit(racer) for _ in range(6)]]

    assert len(side_effects) == 1
    assert sum(1 for o in outcomes if o.executed) == 1
    assert len(built.store.list_actions("cached-replay")) == 1
    built.store.close()
    built.service.close()


def test_health_exposes_cache_counters(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://127.0.0.1:6379/0")
    provider = build_provider("mock")
    assert isinstance(provider, CachedProvider)
    provider.client = _FakeRedis()
    asyncio.run(provider.complete("health check prompt", role="planner", schema="planner_plan"))
    asyncio.run(provider.complete("health check prompt", role="planner", schema="planner_plan"))

    built = build_engine(str(tmp_path), provider_kind="mock")
    built.provider = provider
    monkeypatch.setattr(api_main, "engine", built)

    async def _get_health() -> httpx.Response:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api_main.app),
            base_url="http://test",
        ) as client:
            return await client.get("/health")

    resp = asyncio.run(_get_health())
    assert resp.status_code == 200
    body = resp.json()
    assert body["cache_hits"] == 1
    assert body["cache_misses"] == 1
    assert body["cache_backend"] == "redis"
    built.store.close()
    built.service.close()
