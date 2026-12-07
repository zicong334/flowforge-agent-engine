"""Static DAG validation: cycles, orphans, unknown actions, bad conditions."""
from __future__ import annotations

import pytest

from engine.dag import build_dag, validate_dag, validate_workflow
from engine.dsl import load_workflow
from engine.errors import DagValidationError


def _codes(workflow, registry=None):
    issues = validate_dag(build_dag(workflow), registry)
    return {issue.code for issue in issues}


def test_cycle_is_detected():
    workflow = load_workflow(
        {
            "id": "cyclic",
            "nodes": [
                {"id": "a", "type": "action_node", "requires": ["c"], "config": {"action": "run_preflight_check"}},
                {"id": "b", "type": "action_node", "requires": ["a"], "config": {"action": "run_preflight_check"}},
                {"id": "c", "type": "action_node", "requires": ["b"], "config": {"action": "run_preflight_check"}},
            ],
        }
    )
    assert "cycle_detected" in _codes(workflow)


def test_self_loop_is_detected():
    workflow = load_workflow(
        {
            "id": "selfloop",
            "nodes": [
                {"id": "a", "type": "action_node", "requires": ["a"], "config": {"action": "run_preflight_check"}},
            ],
        }
    )
    assert "self_loop" in _codes(workflow)


def test_unknown_dependency_is_detected():
    workflow = load_workflow(
        {
            "id": "unknown_dep",
            "nodes": [
                {"id": "a", "type": "action_node", "requires": ["ghost"], "config": {"action": "run_preflight_check"}},
            ],
        }
    )
    assert "unknown_dependency" in _codes(workflow)


def test_orphan_node_is_detected():
    workflow = load_workflow(
        {
            "id": "orphan",
            "nodes": [
                {"id": "a", "type": "action_node", "requires": [], "config": {"action": "run_preflight_check"}},
                {"id": "b", "type": "action_node", "requires": ["a"], "config": {"action": "run_preflight_check"}},
                {"id": "c", "type": "action_node", "requires": ["ghost"], "config": {"action": "run_preflight_check"}},
            ],
        }
    )
    codes = _codes(workflow)
    assert "unknown_dependency" in codes
    assert "orphan_node" in codes


def test_unregistered_action_is_blocked(engine):
    workflow = load_workflow(
        {
            "id": "bad_action",
            "nodes": [
                {"id": "a", "type": "action_node", "config": {"action": "does_not_exist"}},
            ],
        }
    )
    assert "unregistered_action" in _codes(workflow, engine.registry)
    with pytest.raises(DagValidationError):
        validate_workflow(workflow, engine.registry)


def test_invalid_condition_is_detected():
    workflow = load_workflow(
        {
            "id": "bad_condition",
            "nodes": [
                {"id": "a", "type": "action_node", "config": {"action": "run_preflight_check"}},
                {"id": "b", "type": "action_node", "requires": ["a"], "config": {"action": "run_preflight_check"}},
            ],
            "edges": [{"from": "a", "to": "b", "when": "a.score >>> 2"}],
        }
    )
    assert "invalid_condition" in _codes(workflow)


def test_duplicate_node_id_is_detected():
    workflow = load_workflow(
        {
            "id": "dupe",
            "nodes": [
                {"id": "a", "type": "action_node", "config": {"action": "run_preflight_check"}},
                {"id": "a", "type": "action_node", "config": {"action": "run_preflight_check"}},
            ],
        }
    )
    assert "duplicate_node_id" in _codes(workflow)


def test_valid_workflow_passes(engine):
    workflow = load_workflow(
        {
            "id": "ok",
            "nodes": [
                {"id": "a", "type": "action_node", "config": {"action": "run_preflight_check"}},
                {"id": "b", "type": "action_node", "requires": ["a"], "config": {"action": "create_change_ticket"}},
            ],
            "edges": [{"from": "a", "to": "b", "when": "a.ok == true"}],
        }
    )
    dag = validate_workflow(workflow, engine.registry)
    assert dag.roots == ["a"]
