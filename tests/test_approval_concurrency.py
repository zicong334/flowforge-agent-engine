"""A human approval decision must be atomic: exactly one winner."""
from __future__ import annotations

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from engine.errors import ConcurrentApprovalError
from engine.state import ApprovalStatus
from guards.approval import ApprovalManager


@pytest.mark.concurrency
def test_concurrent_approval_has_single_winner(engine):
    manager = ApprovalManager(engine.store)
    record = manager.request(
        run_id="approval-run", node_id="approval_gate", action_name="trigger_release_webhook"
    )
    barrier = threading.Barrier(6)
    outcomes = []

    def decider(decision):
        barrier.wait()
        try:
            outcomes.append(("ok", manager.decide(record.approval_id, decision, actor="racer")))
        except ConcurrentApprovalError as exc:
            outcomes.append(("conflict", str(exc)))

    with ThreadPoolExecutor(max_workers=6) as pool:
        for future in [pool.submit(decider, "APPROVED") for _ in range(6)]:
            future.result()

    winners = [item for item in outcomes if item[0] == "ok"]
    conflicts = [item for item in outcomes if item[0] == "conflict"]
    assert len(winners) == 1, "exactly one decision may win the race"
    assert len(conflicts) == 5
    assert manager.get(record.approval_id).status == ApprovalStatus.APPROVED.value


@pytest.mark.concurrency
def test_concurrent_reject_and_approve_conflict(engine):
    manager = ApprovalManager(engine.store)
    record = manager.request(run_id="approval-run-2", node_id="gate")
    barrier = threading.Barrier(2)
    results = []

    def decider(decision):
        barrier.wait()
        try:
            results.append(("ok", manager.decide(record.approval_id, decision).status))
        except ConcurrentApprovalError:
            results.append(("conflict", None))

    with ThreadPoolExecutor(max_workers=2) as pool:
        for future in [pool.submit(decider, "APPROVED"), pool.submit(decider, "REJECTED")]:
            future.result()

    assert sum(1 for item in results if item[0] == "ok") == 1
    assert manager.get(record.approval_id).status in (
        ApprovalStatus.APPROVED.value,
        ApprovalStatus.REJECTED.value,
    )


def test_double_decision_raises(engine):
    manager = ApprovalManager(engine.store)
    record = manager.request(run_id="approval-run-3", node_id="gate")
    manager.decide(record.approval_id, "APPROVED", actor="a")
    with pytest.raises(ConcurrentApprovalError):
        manager.decide(record.approval_id, "REJECTED", actor="b")
