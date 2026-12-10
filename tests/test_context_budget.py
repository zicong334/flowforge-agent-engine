"""Context budget clipping for the LLM-facing payloads.

A long chain must not grow the prompt without bound: node outputs that
would blow the budget are clipped (per-string marker, then a structural
preview envelope) before they reach the provider, while the live run
context keeps full values for routing and interpolation.
"""
from __future__ import annotations

import json

from engine.budget import clip_for_budget
from engine.factory import build_engine
from llm.mock import DeterministicMockProvider

HUGE = "x" * 40_000


class RecordingMock(DeterministicMockProvider):
    """Deterministic mock that also records what the runner handed it."""

    def __init__(self) -> None:
        super().__init__()
        self.calls = []

    async def complete(self, prompt, *, role=None, schema=None, context=None):
        self.calls.append(
            {
                "role": role,
                "prompt": prompt,
                "context": json.loads(json.dumps(context, ensure_ascii=False, default=str)),
            }
        )
        return await super().complete(prompt, role=role, schema=schema, context=context)


def _long_chain_workflow():
    return {
        "id": "budget_chain",
        "nodes": [
            {
                "id": "plan",
                "type": "planner_agent",
                "requires": [],
                "config": {
                    "plan_steps": [
                        {"id": "s1", "description": HUGE, "target_action": "create_change_ticket"}
                    ]
                },
            },
            {
                "id": "w1",
                "type": "worker_agent",
                "requires": ["plan"],
                "config": {
                    "target_action": "create_change_ticket",
                    "params": {"title": "budget"},
                },
            },
            {
                "id": "a1",
                "type": "action_node",
                "requires": ["w1"],
                "config": {"action": "create_change_ticket", "params": {"title": "budget"}},
            },
            {
                "id": "w2",
                "type": "worker_agent",
                "requires": ["a1"],
                "config": {
                    "target_action": "update_rollout_config",
                    "params": {"service": "core-api", "version": "v2"},
                },
            },
            {
                "id": "a2",
                "type": "action_node",
                "requires": ["w2"],
                "config": {
                    "action": "update_rollout_config",
                    "params": {"service": "core-api", "version": "v2"},
                },
            },
            {
                "id": "critic",
                "type": "critic_agent",
                "requires": ["a2"],
                "config": {"approved": True, "score": 0.9},
            },
        ],
        "edges": [],
    }


def _size(value) -> int:
    return len(json.dumps(value, ensure_ascii=False, default=str))


def test_clip_for_budget_never_mutates_the_original():
    value = {"blob": "y" * 500, "keep": "small"}
    clipped, was = clip_for_budget(value, 120)
    assert was is True
    assert value["blob"] == "y" * 500, "the live context must keep full values"
    assert _size(clipped) <= 200


def test_small_values_pass_through_untouched():
    value = {"blob": "small", "n": 1}
    clipped, was = clip_for_budget(value, 6000)
    assert was is False and clipped == value


def test_budget_zero_disables_clipping():
    clipped, was = clip_for_budget({"blob": HUGE}, 0)
    assert was is False and clipped["blob"] == HUGE


async def test_long_chain_critic_sees_a_budgeted_upstream(tmp_path):
    engine = build_engine(tmp_path, provider_kind="mock")
    recording = RecordingMock()
    engine.runner.provider = recording
    engine.runner.ctx_budget_chars = 6000

    result = await engine.runner.start(_long_chain_workflow(), {})
    assert result.status.value == "SUCCEEDED", result.status

    critic_calls = [c for c in recording.calls if c["role"] == "critic"]
    assert critic_calls, "the critic node must have run"
    upstream = critic_calls[-1]["context"]["upstream"]
    assert _size(upstream) <= 6000 + 100, (
        "the critic must not receive an unbounded upstream blob"
    )
    assert "chars truncated]" in json.dumps(upstream, ensure_ascii=False), (
        "clipped content must stay visible as a marker, not vanish silently"
    )

    # the clip is observable in the persisted timeline
    row = engine.store.get_run(result.run_id)
    timeline = json.loads(row["context_json"])["timeline"]
    assert any(event["kind"] == "context.clipped" for event in timeline)

    # routing and interpolation still saw the FULL values
    plan_node = engine.store.get_node(result.run_id, "plan")
    assert HUGE[:100] in plan_node["output_json"], "node_executions keeps full outputs"


async def test_budget_zero_keeps_the_full_blob(tmp_path):
    engine = build_engine(tmp_path, provider_kind="mock")
    recording = RecordingMock()
    engine.runner.provider = recording
    engine.runner.ctx_budget_chars = 0

    result = await engine.runner.start(_long_chain_workflow(), {})
    assert result.status.value == "SUCCEEDED"
    critic_calls = [c for c in recording.calls if c["role"] == "critic"]
    upstream = critic_calls[-1]["context"]["upstream"]
    assert _size(upstream) > 30_000
