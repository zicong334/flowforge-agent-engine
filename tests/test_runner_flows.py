"""Orchestrator behaviour: parallel fan-out, fan-in and conditional routing."""
from __future__ import annotations

import asyncio
import time

from actions.registry import ActionSpec
from engine.state import RunStatus


async def test_parallel_fanout_starts_together_and_fans_in(engine):
    marks = []

    async def slow_probe(ctx):
        marks.append(("start", time.perf_counter(), ctx.node_id))
        await asyncio.sleep(0.3)
        marks.append(("end", time.perf_counter(), ctx.node_id))
        return {"ok": True}

    engine.registry.register(
        ActionSpec(
            name="slow_probe",
            description="test probe",
            handler=slow_probe,
            side_effecting=False,
            compensable=False,
        )
    )
    workflow = {
        "id": "parallel_case",
        "nodes": [
            {"id": "a", "type": "action_node", "config": {"action": "slow_probe"}},
            {"id": "b", "type": "action_node", "config": {"action": "slow_probe"}},
            {
                "id": "c",
                "type": "action_node",
                "requires": ["a", "b"],
                "config": {"action": "slow_probe"},
            },
        ],
        "edges": [],
    }
    result = await engine.runner.start(workflow, {})
    assert result.status is RunStatus.SUCCEEDED

    starts = {node_id: ts for kind, ts, node_id in marks if kind == "start"}
    ends = {node_id: ts for kind, ts, node_id in marks if kind == "end"}
    assert abs(starts["a"] - starts["b"]) < 0.1, "the fan-out branch must start concurrently"
    assert starts["c"] >= max(ends["a"], ends["b"]), "the fan-in node waits for both branches"


async def test_conditional_routing_picks_exactly_one_branch(engine):
    workflow = {
        "id": "routing_case",
        "nodes": [
            {"id": "review", "type": "critic_agent", "config": {"score": 0.9, "approved": True}},
            {
                "id": "good",
                "type": "action_node",
                "requires": ["review"],
                "config": {"action": "create_change_ticket", "params": {"title": "good"}},
            },
            {
                "id": "bad",
                "type": "action_node",
                "requires": ["review"],
                "config": {"action": "send_oncall_alert", "params": {"message": "bad"}},
            },
        ],
        "edges": [
            {"from": "review", "to": "good", "when": "review.approved == true"},
            {"from": "review", "to": "bad", "when": "review.approved == false"},
        ],
    }
    result = await engine.runner.start(workflow, {})
    statuses = {item["node_id"]: item["status"] for item in result.nodes}
    assert statuses["good"] == "SUCCEEDED"
    assert statuses["bad"] == "SKIPPED"
    assert result.status is RunStatus.SUCCEEDED


async def test_conditional_routing_flips_with_the_score(engine):
    workflow = {
        "id": "routing_case_low",
        "nodes": [
            {"id": "review", "type": "critic_agent", "config": {"score": 0.2, "approved": False}},
            {
                "id": "good",
                "type": "action_node",
                "requires": ["review"],
                "config": {"action": "create_change_ticket", "params": {"title": "good"}},
            },
            {
                "id": "bad",
                "type": "action_node",
                "requires": ["review"],
                "config": {"action": "send_oncall_alert", "params": {"message": "bad"}},
            },
        ],
        "edges": [
            {"from": "review", "to": "good", "when": "review.approved == true"},
            {"from": "review", "to": "bad", "when": "review.approved == false"},
        ],
    }
    result = await engine.runner.start(workflow, {})
    statuses = {item["node_id"]: item["status"] for item in result.nodes}
    assert statuses["bad"] == "SUCCEEDED"
    assert statuses["good"] == "SKIPPED"


async def test_high_risk_action_pauses_until_approved(engine):
    workflow = {
        "id": "high_risk_case",
        "nodes": [
            {
                "id": "release",
                "type": "action_node",
                "config": {"action": "trigger_release_webhook", "params": {"version": "v9"}},
            }
        ],
        "edges": [],
    }
    result = await engine.runner.start(workflow, {})
    assert result.status is RunStatus.WAITING_APPROVAL
    assert engine.service.side_effect_count("trigger_release_webhook") == 0

    pending = [item for item in result.approvals if item["status"] == "PENDING"]
    result2 = await engine.runner.decide_approval(
        result.run_id, pending[0]["approval_id"], "APPROVED", actor="tester"
    )
    assert result2.status is RunStatus.SUCCEEDED
    assert engine.service.side_effect_count("trigger_release_webhook") == 1


async def test_approval_required_false_skips_the_gate(engine):
    workflow = {
        "id": "no_gate_case",
        "nodes": [
            {
                "id": "release",
                "type": "action_node",
                "config": {
                    "action": "trigger_release_webhook",
                    "approval_required": False,
                    "params": {"version": "v9"},
                },
            }
        ],
        "edges": [],
    }
    result = await engine.runner.start(workflow, {})
    assert result.status is RunStatus.SUCCEEDED
    assert engine.service.side_effect_count("trigger_release_webhook") == 1


async def test_unknown_workflow_is_rejected(engine):
    from engine.errors import DagValidationError

    workflow = {
        "id": "invalid",
        "nodes": [{"id": "a", "type": "action_node", "config": {"action": "nope"}}],
    }
    try:
        await engine.runner.start(workflow, {})
    except DagValidationError as exc:
        assert any(issue["code"] == "unregistered_action" for issue in exc.issues)
    else:  # pragma: no cover
        raise AssertionError("the runner must reject an unregistered action")
