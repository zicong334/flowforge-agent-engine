"""Saga compensation order, irreversible boundaries and failing compensators."""
from __future__ import annotations

from actions.faults import FaultInjector
from engine.state import RunStatus


def _workflow(with_rollout: bool = True, with_alert: bool = False):
    nodes = [
        {"id": "plan", "type": "planner_agent", "config": {"plan_steps": [
            {"id": "s1", "description": "开单", "target_action": "create_change_ticket"}]}},
        {
            "id": "create_ticket",
            "type": "action_node",
            "requires": ["plan"],
            "config": {"action": "create_change_ticket", "params": {"title": "saga"}},
        },
    ]
    requires = ["create_ticket"]
    if with_rollout:
        nodes.append(
            {
                "id": "rollout",
                "type": "action_node",
                "requires": ["create_ticket"],
                "config": {
                    "action": "update_rollout_config",
                    "params": {"service": "core-api", "version": "v2", "traffic_percent": 10},
                },
            }
        )
        requires = ["rollout"]
    if with_alert:
        nodes.append(
            {
                "id": "notify",
                "type": "action_node",
                "requires": requires,
                "config": {"action": "send_oncall_alert", "params": {"message": "boom"}},
            }
        )
        requires = ["notify"]
    nodes.append(
        {
            "id": "release",
            "type": "action_node",
            "requires": requires,
            "config": {
                "action": "trigger_release_webhook",
                "approval_required": False,
                "params": {"service": "core-api", "version": "v2"},
            },
        }
    )
    return {"id": "saga_case", "nodes": nodes, "edges": []}


async def test_compensation_runs_in_reverse_commit_order(engine):
    injector = FaultInjector.from_config([{"kind": "business_error", "target": "release"}])
    result = await engine.runner.start(_workflow(), {}, injector=injector)

    assert result.status is RunStatus.ROLLED_BACK
    order = [event["message"] for event in result.timeline if event["kind"] == "compensation.executed"]
    assert order == ["update_rollout_config", "create_change_ticket"]
    assert engine.service.side_effect_count("revert_rollout_config") == 1
    assert engine.service.side_effect_count("close_change_ticket") == 1


async def test_single_effect_rollback(engine):
    injector = FaultInjector.from_config([{"kind": "business_error", "target": "release"}])
    result = await engine.runner.start(_workflow(with_rollout=False), {}, injector=injector)
    assert result.status is RunStatus.ROLLED_BACK
    order = [event["message"] for event in result.timeline if event["kind"] == "compensation.executed"]
    assert order == ["create_change_ticket"]


async def test_irreversible_action_yields_compensation_failed(engine):
    injector = FaultInjector.from_config([{"kind": "business_error", "target": "release"}])
    result = await engine.runner.start(_workflow(with_alert=True), {}, injector=injector)

    assert result.status is RunStatus.COMPENSATION_FAILED
    assert result.interventions, "an intervention list must be produced"
    assert any(item["action"] == "send_oncall_alert" for item in result.interventions)
    skipped = [
        item["action_name"]
        for item in result.compensations
        if item["status"] == "SKIPPED_NON_COMPENSABLE"
    ]
    assert skipped == ["send_oncall_alert"]
    assert engine.service.side_effect_count("close_change_ticket") == 1


async def test_failing_compensator_yields_compensation_failed(engine):
    injector = FaultInjector.from_config(
        [
            {"kind": "business_error", "target": "release"},
            {"kind": "compensation_failure", "target": "close_change_ticket", "times": 5},
        ]
    )
    result = await engine.runner.start(_workflow(with_rollout=False), {}, injector=injector)
    assert result.status is RunStatus.COMPENSATION_FAILED
    assert result.interventions
    failed = [item for item in result.compensations if item["status"] == "FAILED"]
    assert failed and failed[0]["action_name"] == "create_change_ticket"


async def test_compensation_log_keeps_commit_order(engine):
    injector = FaultInjector.from_config([{"kind": "business_error", "target": "release"}])
    result = await engine.runner.start(_workflow(), {}, injector=injector)
    stack = [item["action_name"] for item in result.compensations]
    assert stack == ["create_change_ticket", "update_rollout_config"]
    ids = [item["comp_id"] for item in result.compensations]
    assert ids == sorted(ids), "the stack is ordered by the actual commit time"
