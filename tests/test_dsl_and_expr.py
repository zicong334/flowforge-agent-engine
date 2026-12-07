"""DSL parsing (JSON/YAML) and the safe condition expression language."""
from __future__ import annotations

import json

import pytest

from engine.dsl import dump_workflow, load_workflow
from engine.expr import ExpressionError, evaluate_condition, normalize_literals, parse_condition


def test_json_and_yaml_produce_the_same_workflow(tmp_path):
    document = {
        "id": "demo",
        "name": "demo",
        "nodes": [
            {"id": "a", "type": "action_node", "config": {"action": "run_preflight_check"}},
            {
                "id": "b",
                "type": "action_node",
                "requires": ["a"],
                "config": {"action": "create_change_ticket", "params": {"title": "x"}},
            },
        ],
        "edges": [{"from": "a", "to": "b", "when": "a.ok == true"}],
    }
    json_path = tmp_path / "wf.json"
    json_path.write_text(json.dumps(document), encoding="utf-8")
    yaml_path = tmp_path / "wf.yaml"
    yaml_path.write_text(
        "\n".join(
            [
                "id: demo",
                "name: demo",
                "nodes:",
                "  - id: a",
                "    type: action_node",
                "    config:",
                "      action: run_preflight_check",
                "  - id: b",
                "    type: action_node",
                "    requires: [a]",
                "    config:",
                "      action: create_change_ticket",
                "      params:",
                "        title: x",
                "edges:",
                "  - from: a",
                "    to: b",
                "    when: a.ok == true",
            ]
        ),
        encoding="utf-8",
    )
    from_json = load_workflow(json_path)
    from_yaml = load_workflow(yaml_path)
    assert from_json.id == from_yaml.id == "demo"
    assert [node.id for node in from_json.nodes] == [node.id for node in from_yaml.nodes]
    assert from_json.edges[0].from_ == "a"
    assert from_yaml.edges[0].when == "a.ok == true"


def test_workflow_round_trip():
    workflow = load_workflow(
        {
            "id": "rt",
            "nodes": [{"id": "a", "type": "planner_agent", "config": {"risk_level": "high"}}],
        }
    )
    dumped = json.loads(dump_workflow(workflow, "json"))
    assert dumped["nodes"][0]["config"]["risk_level"] == "high"
    assert "risk_level" in dump_workflow(workflow, "yaml")


def test_expression_evaluation():
    context = {
        "critic": {"score": 0.82, "approved": True},
        "inputs": {"env": "prod"},
        "plan": {"steps": [{"id": "s1"}]},
    }
    assert evaluate_condition("critic.score >= 0.7", context) is True
    assert evaluate_condition("critic.score < 0.7", context) is False
    assert evaluate_condition("critic.approved == true", context) is True
    assert evaluate_condition("inputs.env == 'prod'", context) is True
    assert evaluate_condition("plan.steps[0].id == 's1'", context) is True
    assert evaluate_condition("not critic.approved", context) is False
    assert evaluate_condition("critic.score > 0.5 and inputs.env == 'prod'", context) is True


def test_expression_normalizes_json_literals():
    assert normalize_literals("a == true") == "a == True"
    assert normalize_literals("a == false") == "a == False"
    assert normalize_literals("'true' == 'true'") == "'true' == 'true'"


def test_expression_rejects_unsafe_syntax():
    for expression in (
        "__import__('os').system('echo hi')",
        "open('/etc/passwd')",
        "1 + 1",
        "critic.score.__class__",
    ):
        with pytest.raises(ExpressionError):
            parse_condition(expression)


def test_unknown_identifier_raises():
    with pytest.raises(ExpressionError):
        evaluate_condition("missing.value == 1", {})
