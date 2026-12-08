"""Worker parameter contract and provider agnostic LLM fault injection.

These two behaviours were the real gaps the real-model batch exposed: a real
model answers with a differently shaped `params` object, and the LLM level
fault injector used to live inside the deterministic mock only.
"""
from __future__ import annotations

import json

import pytest

from actions.faults import FaultInjector
from engine.errors import SchemaValidationError
from engine.state import RunStatus
from llm.base import LLMProvider, LLMRaw, LLMUsage


class _StubProvider(LLMProvider):
    """Always answers correctly; the fault has to come from the shared hook."""

    name = "stub-always-valid"
    max_schema_attempts = 3

    def __init__(
        self,
        *,
        drop_params_on_generate: bool = False,
        always_drop: bool = False,
        claim_action: str = None,
        claim_params: dict = None,
    ):
        self.generate_calls = 0
        self.repair_calls = 0
        self.drop_params_on_generate = drop_params_on_generate
        self.always_drop = always_drop
        # a real model sometimes names a *different* registered action than the
        # one the node expects; the contract must still follow the node
        self.claim_action = claim_action
        self.claim_params = claim_params

    async def generate(self, prompt, *, role, schema=None, context=None):
        self.generate_calls += 1
        drop = self.drop_params_on_generate or self.always_drop
        return LLMRaw(
            text=self._answer(
                role,
                context,
                drop_params=drop,
                claim_action=self.claim_action,
                claim_params=self.claim_params,
            ),
            usage=LLMUsage(total_tokens=1),
            model="stub",
        )

    async def repair(self, raw_text, error, *, role, schema=None, context=None):
        self.repair_calls += 1
        return LLMRaw(
            text=self._answer(role, context, drop_params=self.always_drop),
            usage=LLMUsage(total_tokens=1),
            model="stub",
        )

    @staticmethod
    def _answer(role, context, *, drop_params, claim_action=None, claim_params=None):
        context = dict(context or {})
        if role == "planner":
            return json.dumps(
                {
                    "goal": "complete the change workflow",
                    "steps": [
                        {"id": "s1", "description": "预检", "target_action": "run_preflight_check"}
                    ],
                    "risk_level": "low",
                }
            )
        if role == "worker":
            params = {} if drop_params else dict(context.get("params") or {})
            action_name = context.get("target_action") or "run_preflight_check"
            if claim_action is not None:
                action_name = claim_action
                params = dict(claim_params or {})
            return json.dumps(
                {
                    "action_name": action_name,
                    "params": params,
                    "rationale": "derived from the contract",
                }
            )
        return json.dumps(
            {"score": 0.9, "approved": True, "risks": [], "reasoning": "looks fine"}
        )


def _planner(nid="plan"):
    return {
        "id": nid,
        "type": "planner_agent",
        "requires": [],
        "config": {
            "plan_steps": [{"id": "s1", "description": "预检", "target_action": "run_preflight_check"}]
        },
    }


def _action(nid, act, params=None, requires=None, **extra):
    config = {"action": act, "params": params or {}}
    config.update(extra)
    return {"id": nid, "type": "action_node", "requires": requires or [], "config": config}


WORKER_WORKFLOW = {
    "id": "worker_contract",
    "nodes": [
        _planner(),
        {
            "id": "w1",
            "type": "worker_agent",
            "requires": ["plan"],
            "config": {
                "target_action": "run_preflight_check",
                "params": {"service": "core-api", "env": "prod"},
            },
        },
        _action("check", "run_preflight_check", {"service": "{{ w1.params.service }}"}, requires=["w1"]),
    ],
    "edges": [],
}


# ------------------------------------------------------- parameter contract
async def test_a_missing_required_param_is_filled_by_a_repair_round(engine):
    provider = _StubProvider(drop_params_on_generate=True)
    engine.runner.provider = provider
    result = await engine.runner.start(WORKER_WORKFLOW, {})

    assert result.status is RunStatus.SUCCEEDED
    worker = next(item for item in result.nodes if item["node_id"] == "w1")
    assert worker["output"]["params"]["service"] == "core-api", (
        "the required param must be restored by the repair round"
    )
    assert worker["output"]["repaired"] is True
    assert provider.repair_calls == 1

    # the downstream template must now resolve instead of rendering empty
    check = next(item for item in result.nodes if item["node_id"] == "check")
    assert check["output"]["result"]["service"] == "core-api"


async def test_a_param_that_is_never_provided_fails_the_node(engine):
    provider = _StubProvider(always_drop=True)
    engine.runner.provider = provider
    result = await engine.runner.start(WORKER_WORKFLOW, {})

    assert result.status is RunStatus.FAILED
    worker = next(item for item in result.nodes if item["node_id"] == "w1")
    assert worker["status"] == "FAILED"
    assert worker["error_type"] == "SchemaValidationError"
    assert "service" in worker["error"]


async def test_the_worker_prompt_states_the_required_keys(engine):
    node = engine.runner.registry  # noqa: F841 - readability only
    from engine.dsl import load_workflow

    workflow = load_workflow(WORKER_WORKFLOW)
    prompt = engine.runner._build_prompt(
        workflow.nodes[1], workflow, {"inputs": {}}, "worker"
    )
    assert "REQUIRES these params keys: service" in prompt
    assert "core-api" in prompt, "the expected values must be visible to the model"


async def test_the_contract_follows_the_expected_action_not_the_claimed_one(engine):
    """A model naming another registered action must still satisfy the node contract."""
    provider = _StubProvider(
        claim_action="create_change_ticket", claim_params={"title": "some ticket"}
    )
    engine.runner.provider = provider
    result = await engine.runner.start(WORKER_WORKFLOW, {})

    assert result.status is RunStatus.SUCCEEDED
    worker = next(item for item in result.nodes if item["node_id"] == "w1")
    # the node expects run_preflight_check (required: service), so the params
    # of the claimed create_change_ticket do not satisfy the contract
    assert worker["output"]["repaired"] is True
    assert worker["output"]["params"]["service"] == "core-api"
    assert provider.repair_calls == 1
    check = next(item for item in result.nodes if item["node_id"] == "check")
    assert check["output"]["result"]["service"] == "core-api"


async def test_the_param_repair_round_does_not_consume_the_fault_budget(engine):
    """The contract repair calls provider.repair() directly, so no LLM fault is spent."""
    provider = _StubProvider(drop_params_on_generate=True)
    engine.runner.provider = provider
    # "check" is an action node: no LLM completion ever targets it, so this
    # fault can only be consumed if the contract repair went through the hook
    injector = FaultInjector.from_config(
        [{"kind": "malformed_json", "target": "check", "times": 1}]
    )
    result = await engine.runner.start(WORKER_WORKFLOW, {}, injector=injector)

    assert result.status is RunStatus.SUCCEEDED
    worker = next(item for item in result.nodes if item["node_id"] == "w1")
    assert worker["output"]["params"]["service"] == "core-api"
    assert provider.repair_calls == 1
    assert injector.pending() == [
        {"kind": "malformed_json", "target": "check", "times": 1, "message": "", "payload": {}}
    ], "the contract repair round must not consume an LLM fault"


# --------------------------------------------- provider agnostic fault hook
async def test_the_fault_hook_applies_to_a_non_mock_provider(engine):
    provider = _StubProvider()
    engine.runner.provider = provider
    injector = FaultInjector.from_config(
        [{"kind": "malformed_json", "target": "plan", "times": 1}]
    )
    result = await engine.runner.start(WORKER_WORKFLOW, {}, injector=injector)

    assert result.status is RunStatus.SUCCEEDED
    plan = next(item for item in result.nodes if item["node_id"] == "plan")
    assert plan["output"]["_llm"]["repaired"] is True, (
        "the injected fault must have been repaired by this provider, not by the mock"
    )
    assert provider.repair_calls == 1, (
        "only the injected fault may trigger a repair round"
    )
    worker = next(item for item in result.nodes if item["node_id"] == "w1")
    assert worker["output"]["repaired"] is False


async def test_an_unfixable_schema_fault_still_fails_on_a_non_mock_provider(engine):
    provider = _StubProvider()
    engine.runner.provider = provider
    injector = FaultInjector.from_config(
        [{"kind": "invalid_schema", "target": "plan", "times": 5}]
    )
    result = await engine.runner.start(WORKER_WORKFLOW, {}, injector=injector)

    assert result.status is RunStatus.FAILED
    plan = next(item for item in result.nodes if item["node_id"] == "plan")
    assert plan["error_type"] == "SchemaValidationError"
    assert provider.generate_calls + provider.repair_calls == 3, (
        "the budget must be spent, not exceeded"
    )


async def test_a_hallucinated_action_is_injected_for_a_non_mock_provider(engine):
    provider = _StubProvider()
    engine.runner.provider = provider
    injector = FaultInjector.from_config(
        [{"kind": "hallucinated_action", "target": "w1", "times": 1}]
    )
    result = await engine.runner.start(WORKER_WORKFLOW, {}, injector=injector)

    assert result.status is RunStatus.SUCCEEDED
    worker = next(item for item in result.nodes if item["node_id"] == "w1")
    assert worker["output"]["repaired"] is True
    assert worker["output"]["action_name"] == "run_preflight_check"


# ------------------------------------- explicit rollback node approval rule
async def test_an_explicit_rollback_node_is_gated_by_the_high_risk_rule(engine):
    gated = {
        "id": "rollback_gated",
        "nodes": [
            _planner(),
            _action(
                "rollback",
                "trigger_rollback_webhook",
                {"service": "core-api", "version": "v2"},
                requires=["plan"],
            ),
        ],
        "edges": [],
    }
    result = await engine.runner.start(gated, {})
    assert result.status is RunStatus.WAITING_APPROVAL, (
        "a forward emergency rollback is high risk and must ask a human"
    )

    opt_out = {
        "id": "rollback_opt_out",
        "nodes": [
            _planner(),
            _action(
                "rollback",
                "trigger_rollback_webhook",
                {"service": "core-api", "version": "v2"},
                requires=["plan"],
                approval_required=False,
            ),
        ],
        "edges": [],
    }
    assert (await engine.runner.start(opt_out, {})).status is RunStatus.SUCCEEDED
