"""The real-model routing calibration must not be able to pass by accident.

derive_routing() replaces the offline hardcoded branch with "the executed
branches are exactly the ones the real critic verdict enables". These cases pin
the failure modes that would otherwise only surface in a lucky real run: a
branch that contradicts the verdict, no branch at all, a missing verdict, and
the else fallback.
"""
from __future__ import annotations

from types import SimpleNamespace

from eval.run_benchmark import check_expectations, derive_routing

CRITIC_EDGES = [
    {"from": "review", "to": "release", "when": "review.approved == true"},
    {"from": "review", "to": "hold", "when": "review.approved == false"},
]

THREE_WAY_EDGES = [
    {"from": "review", "to": "branch_high", "when": "review.score >= 0.8"},
    {"from": "review", "to": "branch_mid", "when": "review.score >= 0.5 and review.score < 0.8"},
    {"from": "review", "to": "branch_low", "when": "else"},
]


def _item(edges, inputs=None, variables=None):
    return {
        "case_id": "T-001",
        "workflow": {"edges": edges, "variables": variables or {}},
        "inputs": inputs or {},
    }


def _node(node_id, status, output=None, error_type=None, error=None):
    return {
        "node_id": node_id,
        "status": status,
        "output": output or {},
        "error_type": error_type,
        "error": error,
    }


def _result(nodes, status="SUCCEEDED"):
    return SimpleNamespace(nodes=nodes, status=SimpleNamespace(value=status))


def test_the_executed_branch_must_match_the_real_verdict():
    result = _result(
        [
            _node("review", "SUCCEEDED", {"approved": True, "score": 0.9}),
            _node("release", "SUCCEEDED"),
            _node("hold", "SKIPPED"),
        ]
    )
    routing = derive_routing(_item(CRITIC_EDGES), result)
    assert routing["failures"] == []
    assert routing["branch_nodes"] == ["hold", "release"]
    assert routing["verdicts"][0]["approved"] is True
    assert routing["verdicts"][0]["executed_branches"] == ["release"]


def test_a_branch_that_contradicts_the_verdict_is_a_failure():
    result = _result(
        [
            _node("review", "SUCCEEDED", {"approved": True, "score": 0.9}),
            _node("release", "SKIPPED"),
            _node("hold", "SUCCEEDED"),
        ]
    )
    routing = derive_routing(_item(CRITIC_EDGES), result)
    assert any("do not match" in failure for failure in routing["failures"])


def test_no_branch_at_all_is_a_failure():
    result = _result(
        [
            _node("review", "SUCCEEDED", {"approved": True, "score": 0.9}),
            _node("release", "SKIPPED"),
            _node("hold", "SKIPPED"),
        ]
    )
    routing = derive_routing(_item(CRITIC_EDGES), result)
    assert any("no conditional branch was executed" in failure for failure in routing["failures"])


def test_a_missing_critic_verdict_is_a_failure():
    result = _result(
        [
            _node("review", "SUCCEEDED", {"reasoning": "no verdict at all"}),
            _node("release", "SUCCEEDED"),
            _node("hold", "SKIPPED"),
        ]
    )
    routing = derive_routing(_item(CRITIC_EDGES), result)
    assert any("did not produce a critic verdict" in failure for failure in routing["failures"])


def test_the_else_fallback_follows_the_verdict():
    low = _result(
        [
            _node("review", "SUCCEEDED", {"approved": False, "score": 0.2}),
            _node("branch_high", "SKIPPED"),
            _node("branch_mid", "SKIPPED"),
            _node("branch_low", "SUCCEEDED"),
        ]
    )
    routing = derive_routing(_item(THREE_WAY_EDGES), low)
    assert routing["failures"] == []
    assert routing["verdicts"][0]["expected_branches"] == ["branch_low"]

    high = _result(
        [
            _node("review", "SUCCEEDED", {"approved": True, "score": 0.92}),
            _node("branch_high", "SUCCEEDED"),
            _node("branch_mid", "SKIPPED"),
            _node("branch_low", "SKIPPED"),
        ]
    )
    routing = derive_routing(_item(THREE_WAY_EDGES), high)
    assert routing["failures"] == [], "the else branch must stay off when a sibling matched"
    assert routing["verdicts"][0]["expected_branches"] == ["branch_high"]


def test_a_case_without_conditional_edges_is_not_calibrated():
    result = _result([_node("plan", "SUCCEEDED")])
    assert derive_routing(_item([]), result) is None


def test_a_wrong_run_status_names_the_node_that_failed():
    result = SimpleNamespace(
        status=SimpleNamespace(value="FAILED"),
        nodes=[
            _node("plan", "SUCCEEDED"),
            _node(
                "w1",
                "FAILED",
                error_type="SchemaValidationError",
                error="params is missing the required key(s) ['service']",
            ),
        ],
        timeline=[],
        compensations=[],
        interventions=[],
    )
    failures = check_expectations({"run_status": "SUCCEEDED"}, result, None)
    assert any("run_status expected SUCCEEDED, got FAILED" in item for item in failures)
    assert any("node w1 failed with SchemaValidationError" in item for item in failures)
