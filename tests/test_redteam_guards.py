"""Red team tests for the engine and the four guardrails.

Every test here targets a defect that was found by an adversarial review, so
the assertion is about the *guard*, not about the happy path.
"""
from __future__ import annotations

import asyncio

import pytest

from actions.faults import FaultInjector
from actions.registry import ActionSpec
from engine.dag import build_dag, validate_dag
from engine.dsl import load_workflow
from engine.errors import (
    ActionTimeoutError,
    ApprovalNotFoundError,
    InvalidParameterError,
    InvalidRunStateError,
    SchemaValidationError,
)
from engine.expr import evaluate_condition
from engine.state import ActionStatus, RunStatus
from guards.retry import CircuitBreaker, CircuitBreakerConfig, RetryPolicy, execute_with_retry
from llm.base import LLMProvider, LLMRaw, LLMUsage
from llm.schemas import WorkerActionSpec
from pydantic import ValidationError


# --------------------------------------------------------------------- helpers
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


# ------------------------------------------------- 1. persisted interventions
async def test_interventions_survive_a_reread_of_the_run(engine):
    """A COMPENSATION_FAILED run must keep its manual intervention list."""
    workflow = {
        "id": "irreversible",
        "nodes": [
            _planner(),
            _action("create_ticket", "create_change_ticket", {"title": "x"}, requires=["plan"]),
            _action("notify", "send_oncall_alert", {"message": "m"}, requires=["create_ticket"]),
            _action(
                "release",
                "trigger_release_webhook",
                {"version": "v2"},
                requires=["notify"],
                approval_required=False,
            ),
        ],
        "edges": [],
    }
    injector = FaultInjector.from_config(
        [{"kind": "business_error", "target": "release", "times": 1}]
    )
    result = await engine.runner.start(workflow, {}, injector=injector)
    assert result.status is RunStatus.COMPENSATION_FAILED
    assert result.interventions, "the aborted run must report what a human has to fix"

    fresh = engine.runner.result(result.run_id)
    assert fresh.interventions, "the intervention list must be persisted, not only in memory"
    assert fresh.interventions[0]["action"] == "send_oncall_alert"


# --------------------------------- 2. failure beats a sibling approval pause
async def test_a_failing_sibling_aborts_a_wave_that_waits_for_approval(engine):
    """A paused approval must never hide a failure in the same parallel wave."""
    workflow = {
        "id": "wave_conflict",
        "nodes": [
            _planner(),
            _action(
                "gated",
                "trigger_release_webhook",
                {"version": "v2"},
                requires=["plan"],
            ),
            _action("broken", "create_change_ticket", {"title": "x"}, requires=["plan"]),
        ],
        "edges": [],
    }
    injector = FaultInjector.from_config(
        [{"kind": "business_error", "target": "broken", "times": 1}]
    )
    result = await engine.runner.start(workflow, {}, injector=injector)

    assert result.status is not RunStatus.WAITING_APPROVAL, (
        "the failure in the same wave must win over the pending approval"
    )
    assert result.status is RunStatus.FAILED
    statuses = {item["node_id"]: item["status"] for item in result.nodes}
    assert statuses["broken"] == "FAILED"
    assert statuses["gated"] == "SKIPPED"
    approvals = [item for item in result.approvals]
    assert approvals, "the high risk action did request an approval"
    assert all(item["status"] != "PENDING" for item in approvals), (
        "a pending approval of an aborted run must be cancelled"
    )


# ------------------------------------------- 3. saga compensation idempotency
async def test_a_second_compensation_pass_does_not_repeat_a_settled_step(engine):
    """Re-running compensate() must never fire the external action twice."""
    workflow = {
        "id": "double_compensate",
        "nodes": [
            _planner(),
            _action("create_ticket", "create_change_ticket", {"title": "x"}, requires=["plan"]),
            _action(
                "release",
                "trigger_release_webhook",
                {"version": "v2"},
                requires=["create_ticket"],
                approval_required=False,
            ),
        ],
        "edges": [],
    }
    injector = FaultInjector.from_config(
        [{"kind": "business_error", "target": "release", "times": 1}]
    )
    result = await engine.runner.start(workflow, {}, injector=injector)
    assert result.status is RunStatus.ROLLED_BACK
    after_first = engine.service.side_effect_count("close_change_ticket")
    assert after_first == 1

    outcome = await engine.runner.saga.compensate(result.run_id)
    assert outcome.compensated_count == 1, "the settled step is reported, not re-executed"
    assert engine.service.side_effect_count("close_change_ticket") == after_first, (
        "a second compensation pass repeated an external side effect"
    )


# --------------------------------------------------- 4. terminal run / resume
async def test_resuming_a_finished_run_is_rejected(engine):
    workflow = {
        "id": "terminal",
        "nodes": [_planner(), _action("t", "create_change_ticket", {"title": "x"}, requires=["plan"])],
        "edges": [],
    }
    result = await engine.runner.start(workflow, {})
    assert result.status is RunStatus.SUCCEEDED
    with pytest.raises(InvalidRunStateError):
        await engine.runner.resume(result.run_id)


# ------------------------------------------- 5. idempotency key re-claiming
async def test_a_failed_action_row_is_reclaimed_and_the_side_effect_happens_once(engine):
    workflow = {
        "id": "reclaim",
        "nodes": [_planner(), _action("t", "create_change_ticket", {"title": "x"}, requires=["plan"])],
        "edges": [],
    }
    injector = FaultInjector.from_config(
        [{"kind": "http_500", "target": "t", "times": 1}]
    )
    result = await engine.runner.start(workflow, {}, injector=injector)
    assert result.status is RunStatus.SUCCEEDED
    assert engine.service.side_effect_count("create_change_ticket") == 1
    rows = engine.store.list_actions(result.run_id)
    assert len(rows) == 1, "the failed attempt must reuse the same ledger row"
    assert rows[0]["status"] == ActionStatus.COMMITTED.value


def test_a_stale_in_flight_lease_can_be_taken_over(engine):
    """A crashed worker leaves an IN_FLIGHT row; after the lease it is reclaimable."""
    store = engine.store
    state, row = store.claim_action(
        run_id="run-lease",
        node_id="n1",
        action_name="create_change_ticket",
        idempotency_key="key-lease",
        params={"title": "x"},
        lease_seconds=60.0,
    )
    assert state == "claimed"

    live, _ = store.claim_action(
        run_id="run-lease",
        node_id="n1",
        action_name="create_change_ticket",
        idempotency_key="key-lease",
        params={"title": "x"},
        lease_seconds=60.0,
    )
    assert live == "duplicate", "a live lease must block a second claim"

    # simulate a worker that crashed and left its lease behind
    with store.session() as conn:
        conn.execute(
            "UPDATE action_ledger SET lease_expires_at = ? WHERE idempotency_key = ?",
            ("2000-01-01T00:00:00", "key-lease"),
        )

    stale, _ = store.claim_action(
        run_id="run-lease",
        node_id="n1",
        action_name="create_change_ticket",
        idempotency_key="key-lease",
        params={"title": "x"},
        lease_seconds=60.0,
    )
    assert stale == "claimed", "an expired lease must be reclaimable (crash recovery)"


# ------------------------------------------------- 6. cross run approval abuse
async def test_an_approval_of_another_run_cannot_drive_this_run(engine):
    gated = {
        "id": "gated_a",
        "nodes": [_planner(), _action("gate", "trigger_release_webhook", {"version": "v2"}, requires=["plan"])],
        "edges": [],
    }
    plain = {
        "id": "gated_b",
        "nodes": [_planner(), _action("t", "create_change_ticket", {"title": "x"}, requires=["plan"])],
        "edges": [],
    }
    first = await engine.runner.start(gated, {})
    assert first.status is RunStatus.WAITING_APPROVAL
    approval_id = first.approvals[0]["approval_id"]

    second = await engine.runner.start(plain, {})
    with pytest.raises(ApprovalNotFoundError):
        await engine.runner.decide_approval(second.run_id, approval_id, "APPROVED")


# ------------------------------------------------------- 7. expression parser
def test_attribute_names_after_a_dot_are_not_escaped():
    """`obj.null` / `flags.true` are attribute names, not Python literals."""
    context = {"obj": {"null": 5}, "flags": {"true": 7}}
    assert evaluate_condition("obj.null == 5", context) is True
    assert evaluate_condition("flags.true == 7", context) is True
    assert evaluate_condition("obj.null == 6", context) is False


# --------------------------------------------------- 8. vars in conditions/params
async def test_workflow_variables_reach_conditions_and_param_templates(engine):
    workflow = {
        "id": "vars_case",
        "variables": {"lane": "canary", "ticket_prefix": "CHG"},
        "nodes": [
            _planner(),
            _action(
                "branch_a",
                "create_change_ticket",
                {"title": "{{ vars.ticket_prefix }} for {{ inputs.service }}"},
                requires=["plan"],
            ),
            _action("branch_b", "send_oncall_alert", {"message": "b"}, requires=["plan"]),
        ],
        "edges": [
            {"from": "plan", "to": "branch_a", "when": "vars.lane == " + chr(34) + "canary" + chr(34)},
            {
                "from": "plan",
                "to": "branch_b",
                "when": "not (vars.lane == " + chr(34) + "canary" + chr(34) + ")",
            },
        ],
    }
    result = await engine.runner.start(workflow, {"service": "core-api"})
    assert result.status is RunStatus.SUCCEEDED
    statuses = {item["node_id"]: item["status"] for item in result.nodes}
    assert statuses["branch_a"] == "SUCCEEDED"
    assert statuses["branch_b"] == "SKIPPED"
    output = next(item for item in result.nodes if item["node_id"] == "branch_a")["output"]
    assert output["result"]["title"] == "CHG for core-api", (
        "an inline {{ }} template must be interpolated, not passed through"
    )


# ------------------------------------------------------ 9. LLM attempt budget
class _AlwaysInvalidProvider(LLMProvider):
    name = "always-invalid"
    max_schema_attempts = 3

    def __init__(self) -> None:
        self.generate_calls = 0
        self.repair_calls = 0

    async def generate(self, prompt, *, role, schema=None, context=None):
        self.generate_calls += 1
        return LLMRaw(text="not json at all", usage=LLMUsage(total_tokens=1))

    async def repair(self, raw_text, error, *, role, schema=None, context=None):
        self.repair_calls += 1
        return LLMRaw(text="still not json", usage=LLMUsage(total_tokens=1))


async def test_the_llm_call_budget_is_never_exceeded():
    provider = _AlwaysInvalidProvider()
    with pytest.raises(SchemaValidationError) as excinfo:
        await provider.complete("prompt", role="planner", schema="planner_plan")
    total_calls = provider.generate_calls + provider.repair_calls
    assert total_calls == 3, f"expected exactly 3 backend calls, got {total_calls}"
    assert provider.generate_calls == 1, "generate must be called once, not once per round"
    assert provider.repair_calls == 2
    assert excinfo.value.details["attempts"] == 3


# ------------------------------------------------- 10. params are never swallowed
def test_a_json_string_params_is_parsed_and_a_non_object_is_rejected():
    parsed = WorkerActionSpec.model_validate(
        {"action_name": "create_change_ticket", "params": '{"title": "x"}'}
    )
    assert parsed.params == {"title": "x"}

    with pytest.raises(ValidationError):
        WorkerActionSpec.model_validate(
            {"action_name": "create_change_ticket", "params": "[1, 2]"}
        )
    with pytest.raises(ValidationError):
        WorkerActionSpec.model_validate(
            {"action_name": "create_change_ticket", "params": "not json"}
        )


# ------------------------------------------- 11. breaker must stay unpolluted
async def test_a_non_retryable_error_does_not_trip_the_circuit_breaker():
    breaker = CircuitBreaker(CircuitBreakerConfig(threshold=1, cooldown_s=60))

    async def broken(attempt: int):
        raise InvalidParameterError("bad params")

    with pytest.raises(InvalidParameterError):
        await execute_with_retry(
            broken,
            policy=RetryPolicy(max_attempts=5, base_delay=0.001),
            breaker=breaker,
            key="create_change_ticket",
        )
    assert breaker.failure_count("create_change_ticket") == 0
    assert breaker.state("create_change_ticket") == "closed", (
        "a caller side error must never open the circuit"
    )


# ------------------------------------------------ 12. half open single probe
def test_a_half_open_circuit_only_lets_one_probe_through():
    clock = {"now": 0.0}
    breaker = CircuitBreaker(
        CircuitBreakerConfig(threshold=1, cooldown_s=10), clock=lambda: clock["now"]
    )
    breaker.record_failure("x")
    assert breaker.state("x") == "open"
    assert breaker.allow("x") is False

    clock["now"] = 11.0
    assert breaker.state("x") == "half_open"
    assert breaker.allow("x") is True, "the first probe after the cooldown is allowed"
    assert breaker.allow("x") is False, "a second concurrent caller must be held back"

    breaker.record_success("x")
    assert breaker.state("x") == "closed"
    assert breaker.allow("x") is True


# ------------------------------------------------------ 13. action timeout
async def test_a_hanging_action_is_cut_off_by_the_node_timeout(engine):
    async def _hang(ctx):
        await asyncio.sleep(5)
        return {"never": True}

    engine.registry.register(
        ActionSpec(
            name="hanging_action",
            description="never returns in time",
            handler=_hang,
            compensable=False,
            side_effecting=False,
            max_attempts=2,
            timeout_s=30.0,
        )
    )
    workflow = {
        "id": "timeout_case",
        "nodes": [
            _planner(),
            _action("slow", "hanging_action", {}, requires=["plan"], timeout_s=0.05),
        ],
        "edges": [],
    }
    result = await engine.runner.start(workflow, {})
    node = next(item for item in result.nodes if item["node_id"] == "slow")
    assert node["status"] == "FAILED"
    assert node["error_type"] == "ActionTimeoutError"
    retries = [e for e in result.timeline if e.get("kind") == "action.retry"]
    assert len(retries) == 1, "a timeout is transient and must be retried once (max_attempts=2)"


# ------------------------------------------------------ 14. static validation
def test_a_compensation_only_action_and_an_empty_workflow_are_rejected(engine):
    compensator_only = load_workflow(
        {
            "id": "bad",
            "nodes": [_action("c", "close_change_ticket", {})],
            "edges": [],
        }
    )
    codes = {issue.code for issue in validate_dag(build_dag(compensator_only), engine.registry)}
    assert "non_invocable_action" in codes

    empty = load_workflow({"id": "empty", "nodes": [], "edges": []})
    empty_codes = {issue.code for issue in validate_dag(build_dag(empty), engine.registry)}
    assert "empty_workflow" in empty_codes


# ------------------------------------------- 15. approval semantics precedence
async def test_approval_required_and_high_risk_do_not_contradict_each_other(engine):
    # an explicit approval_required=False disables the gate of a high risk action
    off = {
        "id": "gate_off",
        "nodes": [
            _planner(),
            _action(
                "release",
                "trigger_release_webhook",
                {"version": "v2"},
                requires=["plan"],
                approval_required=False,
            ),
        ],
        "edges": [],
    }
    assert (await engine.runner.start(off, {})).status is RunStatus.SUCCEEDED

    # an explicit high_risk=True enables the gate of a low risk action
    on = {
        "id": "gate_on",
        "nodes": [
            _planner(),
            _action("ticket", "create_change_ticket", {"title": "x"}, requires=["plan"], high_risk=True),
        ],
        "edges": [],
    }
    assert (await engine.runner.start(on, {})).status is RunStatus.WAITING_APPROVAL


# ---------------------------------------------- 16. max_attempts override
async def test_the_node_max_attempts_overrides_the_action_default(engine):
    """A node level max_attempts must win over the registry default (3).

    Note that the per action circuit breaker (threshold 3) caps the number of
    *consecutive* retryable failures, so the override is asserted in the
    reducing direction where the breaker cannot interfere.
    """
    workflow = {
        "id": "attempts",
        "nodes": [
            _planner(),
            _action("t", "create_change_ticket", {"title": "x"}, requires=["plan"], max_attempts=2),
        ],
        "edges": [],
    }
    injector = FaultInjector.from_config([{"kind": "http_500", "target": "t", "times": 2}])
    result = await engine.runner.start(workflow, {}, injector=injector)
    assert result.status is RunStatus.FAILED, (
        "the default budget of 3 would have recovered, the node override of 2 must not"
    )
    retries = [e for e in result.timeline if e.get("kind") == "action.retry"]
    assert len(retries) == 1


async def test_a_node_max_attempts_of_one_never_retries(engine):
    workflow = {
        "id": "attempts_one",
        "nodes": [
            _planner(),
            _action("t", "create_change_ticket", {"title": "x"}, requires=["plan"], max_attempts=1),
        ],
        "edges": [],
    }
    injector = FaultInjector.from_config([{"kind": "http_500", "target": "t", "times": 1}])
    result = await engine.runner.start(workflow, {}, injector=injector)
    assert result.status is RunStatus.FAILED
    assert [e for e in result.timeline if e.get("kind") == "action.retry"] == []
