"""Concurrent submissions of the same idempotency key must collapse into one side effect."""
from __future__ import annotations

import asyncio
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from actions.faults import FaultInjector
from guards.idempotency import IdempotencyGuard


@pytest.mark.concurrency
def test_concurrent_same_key_executes_side_effect_once(engine):
    guard = IdempotencyGuard(engine.store, wait_timeout=20.0, poll_interval=0.02)
    barrier = threading.Barrier(8)
    counter = {"value": 0}
    counter_lock = threading.Lock()

    async def side_effect():
        # hold the in-flight window so every racer collides on the key
        await asyncio.sleep(0.25)
        with counter_lock:
            counter["value"] += 1
        return {"ticket_id": "CHG-CONCURRENT"}

    def racer():
        async def run():
            barrier.wait()
            return await guard.run(
                run_id="race-run",
                node_id="create_ticket",
                action_name="create_change_ticket",
                params={"title": "race"},
                fn=side_effect,
                compensator="close_change_ticket",
                compensable=True,
            )

        return asyncio.run(run())

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = [future.result() for future in [pool.submit(racer) for _ in range(8)]]

    assert counter["value"] == 1, "the side effect must happen exactly once"
    assert sum(1 for item in outcomes if item.executed) == 1
    assert sum(1 for item in outcomes if item.deduplicated) == 7
    assert all(item.result.get("ticket_id") == "CHG-CONCURRENT" for item in outcomes)

    ledger = engine.store.list_actions("race-run")
    assert len(ledger) == 1
    assert ledger[0]["status"] == "COMMITTED"


@pytest.mark.concurrency
def test_concurrent_same_key_shares_one_ledger_row(engine):
    guard = IdempotencyGuard(engine.store, wait_timeout=20.0, poll_interval=0.02)
    barrier = threading.Barrier(4)
    results = []

    async def side_effect():
        await asyncio.sleep(0.1)
        return {"ok": True}

    def racer():
        async def run():
            barrier.wait()
            outcome = await guard.run(
                run_id="race-run-2",
                node_id="rollout",
                action_name="update_rollout_config",
                params={"service": "core-api"},
                fn=side_effect,
            )
            results.append(outcome.idempotency_key)

        asyncio.run(run())

    with ThreadPoolExecutor(max_workers=4) as pool:
        for future in [pool.submit(racer) for _ in range(4)]:
            future.result()

    assert len(set(results)) == 1
    rows = [
        row
        for row in engine.store.list_actions("race-run-2")
        if row["action_name"] == "update_rollout_config"
    ]
    assert len(rows) == 1


def test_sequential_replay_is_deduplicated(engine):
    guard = IdempotencyGuard(engine.store, wait_timeout=5.0, poll_interval=0.01)
    calls = {"count": 0}

    async def side_effect():
        calls["count"] += 1
        return {"ticket_id": "CHG-1"}

    async def main():
        first = await guard.run(
            run_id="replay",
            node_id="n1",
            action_name="create_change_ticket",
            params={"title": "x"},
            fn=side_effect,
        )
        second = await guard.run(
            run_id="replay",
            node_id="n1",
            action_name="create_change_ticket",
            params={"title": "x"},
            fn=side_effect,
        )
        return first, second

    first, second = asyncio.run(main())
    assert first.executed and not first.deduplicated
    assert second.deduplicated and not second.executed
    assert calls["count"] == 1


def test_different_keys_are_not_deduplicated(engine):
    guard = IdempotencyGuard(engine.store, wait_timeout=5.0, poll_interval=0.01)
    calls = {"count": 0}

    async def side_effect():
        calls["count"] += 1
        return {"ok": True}

    async def main():
        await guard.run(
            run_id="multi",
            node_id="n1",
            action_name="create_change_ticket",
            params={"title": "a"},
            fn=side_effect,
        )
        await guard.run(
            run_id="multi",
            node_id="n2",
            action_name="create_change_ticket",
            params={"title": "a"},
            fn=side_effect,
        )

    asyncio.run(main())
    assert calls["count"] == 2
