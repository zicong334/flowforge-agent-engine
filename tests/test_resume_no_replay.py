"""Resume must never replay a committed side effect."""
from __future__ import annotations

import pytest

from engine.errors import InvalidRunStateError
from engine.state import NodeStatus, RunStatus


def _workflow():
    return {
        "id": "resume_case",
        "nodes": [
            {"id": "plan", "type": "planner_agent", "config": {"plan_steps": [
                {"id": "s1", "description": "开单", "target_action": "create_change_ticket"}]}},
            {
                "id": "create_ticket",
                "type": "action_node",
                "requires": ["plan"],
                "config": {"action": "create_change_ticket", "params": {"title": "resume"}},
            },
            {"id": "approval_gate", "type": "approval_gate", "requires": ["create_ticket"]},
            {
                "id": "audit",
                "type": "action_node",
                "requires": ["approval_gate"],
                "config": {"action": "archive_audit_summary", "params": {"content": "done"}},
            },
        ],
        "edges": [],
    }


async def test_resume_after_approval_does_not_replay(engine):
    result = await engine.runner.start(_workflow(), {})
    assert result.status is RunStatus.WAITING_APPROVAL

    ledger_before = engine.store.list_actions(result.run_id)
    effects_before = engine.service.side_effect_count("create_change_ticket")

    pending = [item for item in result.approvals if item["status"] == "PENDING"]
    assert len(pending) == 1

    result2 = await engine.runner.decide_approval(
        result.run_id, pending[0]["approval_id"], "APPROVED", actor="tester"
    )
    assert result2.status is RunStatus.SUCCEEDED

    ledger_after = [
        row for row in engine.store.list_actions(result.run_id)
        if row["action_name"] == "create_change_ticket"
    ]
    assert len(ledger_after) == len([
        row for row in ledger_before if row["action_name"] == "create_change_ticket"
    ]) == 1
    assert engine.service.side_effect_count("create_change_ticket") == effects_before == 1


def _workflow_without_gate():
    return {
        "id": "crash_case",
        "nodes": [
            {"id": "plan", "type": "planner_agent", "config": {"plan_steps": [
                {"id": "s1", "description": "开单", "target_action": "create_change_ticket"}]}},
            {
                "id": "create_ticket",
                "type": "action_node",
                "requires": ["plan"],
                "config": {"action": "create_change_ticket", "params": {"title": "crash"}},
            },
            {
                "id": "rollout",
                "type": "action_node",
                "requires": ["create_ticket"],
                "config": {
                    "action": "update_rollout_config",
                    "params": {"service": "core-api", "version": "v2", "traffic_percent": 10},
                },
            },
        ],
        "edges": [],
    }


async def test_resume_after_crash_reuses_the_ledger(engine):
    """Simulate a crash between the commit and the node status update."""
    result = await engine.runner.start(_workflow_without_gate(), {})
    assert result.status is RunStatus.SUCCEEDED

    effects_before = engine.service.side_effect_count("create_change_ticket")
    ledger_before = len(engine.store.list_actions(result.run_id))
    assert effects_before == 1

    # the process died right after the side effect was committed. The run row
    # reads SUCCEEDED only because the test ran it to completion first; force
    # simulates the RUNNING status a crashed process would have left behind.
    engine.store.upsert_node(
        result.run_id,
        "create_ticket",
        "action_node",
        status=NodeStatus.RUNNING,
        started_at="2026-01-01T00:00:00Z",
    )
    engine.store.update_run(
        result.run_id, force=True, status=RunStatus.RUNNING.value
    )

    result2 = await engine.runner.resume(result.run_id)
    assert engine.service.side_effect_count("create_change_ticket") == effects_before
    assert len(engine.store.list_actions(result.run_id)) == ledger_before
    node = engine.store.get_node(result.run_id, "create_ticket")
    assert node["status"] == NodeStatus.SUCCEEDED.value
    assert int(node["attempt"]) >= 2, "the node attempt counter must grow on a resume"


async def test_resume_of_a_terminal_run_is_rejected(engine):
    """A terminal run must never be driven again."""
    result = await engine.runner.start(_workflow(), {})
    pending = [item for item in result.approvals if item["status"] == "PENDING"]
    await engine.runner.decide_approval(
        result.run_id, pending[0]["approval_id"], "APPROVED", actor="tester"
    )
    effects_before = engine.service.side_effect_count()
    ledger_before = len(engine.store.list_actions(result.run_id))

    with pytest.raises(InvalidRunStateError):
        await engine.runner.resume(result.run_id)
    assert engine.service.side_effect_count() == effects_before
    assert len(engine.store.list_actions(result.run_id)) == ledger_before


async def test_rejected_approval_rolls_back(engine):
    result = await engine.runner.start(_workflow(), {})
    assert result.status is RunStatus.WAITING_APPROVAL
    pending = [item for item in result.approvals if item["status"] == "PENDING"]
    result2 = await engine.runner.decide_approval(
        result.run_id, pending[0]["approval_id"], "REJECTED", actor="tester"
    )
    assert result2.status is RunStatus.ROLLED_BACK
    assert engine.service.side_effect_count("create_change_ticket") == 1
    assert engine.service.side_effect_count("close_change_ticket") == 1
