"""Multi-round real-LLM aggregation maths.

Covers eval.run_benchmark.multi_round_stats: k-of-N case tallies, pass-rate
spread, pooled self-error telemetry and the cost estimate. Synthetic rounds
only - no provider involved.
"""
from __future__ import annotations

from eval.run_benchmark import _llm_self_telemetry, multi_round_stats


def _round(rate: float, tokens: int, health=(10, 2, 1)) -> dict:
    return {
        "end_to_end_pass_rate": rate,
        "total_tokens": tokens,
        "llm_health": {
            "clean_calls": health[0],
            "self_errors": health[1],
            "self_recovered": health[2],
        },
    }


def test_multi_round_stability_and_spread():
    rounds = [_round(1.0, 100), _round(0.5, 200), _round(1.0, 300)]
    case_rows = [
        [{"case_id": "A", "passed": True}, {"case_id": "B", "passed": True}],
        [{"case_id": "A", "passed": True}, {"case_id": "B", "passed": False}],
        [{"case_id": "A", "passed": True}, {"case_id": "B", "passed": False}],
    ]
    m = multi_round_stats(rounds, case_rows, 0.20)
    assert m["rounds"] == 3
    assert m["cases_stable_pass"] == 1  # A passed every round
    assert m["cases_flaky"] == 1  # B passed once
    assert m["flaky_case_ids"] == ["B"]
    assert m["cases_always_fail"] == 0
    assert m["round_pass_rates"] == [1.0, 0.5, 1.0]
    assert m["min_round_pass_rate"] == 0.5
    assert abs(m["pass_rate_mean"] - 0.8333) < 1e-3
    assert m["total_tokens_all_rounds"] == 600
    assert m["cost_usd_estimate"] == 0.0001
    # pooled over three rounds: 6 errors over 30 clean calls
    assert m["llm_health_pooled"]["self_errors"] == 6
    assert m["self_error_rate"] == 0.2
    assert m["self_repair_recovery_rate"] == 0.5


def test_multi_round_without_price_reports_no_cost():
    m = multi_round_stats([_round(1.0, 100)], [[{"case_id": "A", "passed": True}]], 0.0)
    assert m["cost_usd_estimate"] is None


def test_llm_self_telemetry_skips_injected_targets():
    item = {
        "faults": [{"kind": "malformed_json", "target": "w1", "times": 1}],
    }

    class _R:
        nodes = [
            # clean node that self-repaired and recovered
            {
                "node_id": "p1",
                "status": "SUCCEEDED",
                "output": {"_llm": {"attempts": 2, "repaired": True}},
            },
            # injected node - never counted as a self error
            {
                "node_id": "w1",
                "status": "SUCCEEDED",
                "output": {"_llm": {"attempts": 3, "repaired": True}},
            },
            # clean node that hard-failed on the schema loop
            {
                "node_id": "c1",
                "status": "FAILED",
                "error_type": "SchemaValidationError",
                "output": {},
            },
            # clean first-attempt success
            {
                "node_id": "p2",
                "status": "SUCCEEDED",
                "output": {"_llm": {"attempts": 1, "repaired": False}},
            },
        ]

    stats = _llm_self_telemetry(_R(), item)
    # counted: p1 (call+error+recovered), c1 (call+error, unrecovered), p2 (call)
    assert stats == {
        "llm_clean_calls": 3,
        "llm_self_errors": 2,
        "llm_self_recovered": 1,
    }
