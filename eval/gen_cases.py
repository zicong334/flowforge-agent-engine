"""Generate the deterministic workflow / guardrail benchmark case set.

    python -m eval.gen_cases            # regenerate data/eval/workflow_cases.jsonl
    python -m eval.gen_cases --check    # verify the committed file is up to date

The generator is deterministic: the same source always produces the same
JSONL, which keeps the benchmark reproducible and reviewable in a diff.

Case taxonomy
--------------
fault_injection  the case deliberately injects a fault (network, LLM, ...)
hard_boundary    the case asserts a boundary outcome, i.e. the engine must
                 NOT report a clean success (the run has to end in FAILED /
                 COMPENSATION_FAILED, or the approval has to be rejected).
                 This is the counted population for the 20-25% band.
edge_case        fault_injection or hard_boundary (informational union)
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Dict, List

ROOT = Path(__file__).resolve().parent.parent
CASE_FILE = ROOT / "data" / "eval" / "workflow_cases.jsonl"

SCENARIO_COUNTS = {
    "dag_parallel_critic": 25,
    "conditional_routing": 20,
    "transient_fault": 20,
    "saga_compensation": 20,
    "approval_idempotency": 20,
    "llm_schema_healing": 16,
}

TOTAL_CASES = sum(SCENARIO_COUNTS.values())


# --------------------------------------------------------------- node builders
def planner(
    nid: str = "plan",
    steps: Any = None,
    risk: str = "low",
    requires: Any = None,
    description: str = "拆解执行计划",
) -> Dict[str, Any]:
    return {
        "id": nid,
        "type": "planner_agent",
        "description": description,
        "requires": requires or [],
        "config": {
            "risk_level": risk,
            "plan_steps": steps
            or [
                {"id": "s1", "description": "预检", "target_action": "run_preflight_check"},
                {"id": "s2", "description": "开单", "target_action": "create_change_ticket"},
                {"id": "s3", "description": "发布", "target_action": "trigger_release_webhook"},
            ],
        },
    }


def worker(
    nid: str,
    target: str,
    params: Any = None,
    requires: Any = None,
    description: str = "生成动作参数",
) -> Dict[str, Any]:
    return {
        "id": nid,
        "type": "worker_agent",
        "description": description,
        "requires": requires or [],
        "config": {"target_action": target, "params": params or {}},
    }


def critic(
    nid: str,
    score: float,
    approved: bool,
    requires: Any = None,
    risks: Any = None,
    description: str = "复核风险",
) -> Dict[str, Any]:
    return {
        "id": nid,
        "type": "critic_agent",
        "description": description,
        "requires": requires or [],
        "config": {
            "score": score,
            "approved": approved,
            "risks": risks or [],
            "reasoning": "benchmark scenario",
        },
    }


def action(
    nid: str,
    act: str,
    params: Any = None,
    requires: Any = None,
    approval_required: Any = None,
    description: str = "执行业务动作",
) -> Dict[str, Any]:
    config: Dict[str, Any] = {"action": act, "params": params or {}}
    if approval_required is not None:
        config["approval_required"] = approval_required
    return {
        "id": nid,
        "type": "action_node",
        "description": description,
        "requires": requires or [],
        "config": config,
    }


def gate(
    nid: str,
    requires: Any = None,
    act: str = "trigger_release_webhook",
    params: Any = None,
    description: str = "人工审批门禁",
) -> Dict[str, Any]:
    return {
        "id": nid,
        "type": "approval_gate",
        "description": description,
        "requires": requires or [],
        "config": {"action": act, "params": params or {}},
    }


def workflow(
    wid: str,
    nodes: List[Dict[str, Any]],
    edges: Any = None,
    description: str = "",
    inputs_schema: Any = None,
    variables: Any = None,
) -> Dict[str, Any]:
    return {
        "id": wid,
        "version": "1.0",
        "name": wid,
        "description": description,
        "inputs_schema": inputs_schema or {},
        "variables": variables or {},
        "nodes": nodes,
        "edges": edges or [],
    }


def case(
    case_id: str,
    scenario: str,
    title: str,
    workflow_doc: Dict[str, Any],
    inputs: Dict[str, Any],
    expect: Dict[str, Any],
    *,
    fault_injection: bool = False,
    hard_boundary: bool = False,
    tags: Any = None,
) -> Dict[str, Any]:
    return {
        "case_id": case_id,
        "scenario": scenario,
        "title": title,
        "edge_case": bool(fault_injection or hard_boundary),
        "fault_injection": bool(fault_injection),
        "hard_boundary": bool(hard_boundary),
        "workflow": workflow_doc,
        "inputs": inputs,
        "expect": expect,
        "faults": [],
        "tags": tags or [],
    }


# ------------------------------------------------------------------ scenario 1
def build_s1() -> List[Dict[str, Any]]:
    """Parallel DAG orchestration with a critic quality loop."""
    cases: List[Dict[str, Any]] = []
    for i in range(25):
        approved = (i % 5) != 0
        branch_count = 2 + (i % 2)
        services = ["core-db", "core-api", "cache"][:branch_count]
        workers = [
            worker(
                f"preflight_{service}",
                "run_preflight_check",
                {"service": service, "env": "prod"},
                requires=["plan"],
            )
            for service in services
        ]
        worker_ids = [item["id"] for item in workers]
        nodes = [
            planner(),
            *workers,
            action(
                "create_ticket",
                "create_change_ticket",
                {"title": f"release case {i}", "env": "prod"},
                requires=worker_ids,
            ),
            action(
                "rollout",
                "update_rollout_config",
                {"service": "core-api", "version": f"v{i}", "traffic_percent": 10},
                requires=["create_ticket"],
            ),
            critic("review", 0.93 if approved else 0.28, approved, requires=["rollout"]),
            action(
                "release",
                "trigger_release_webhook",
                {"service": "core-api", "version": f"v{i}"},
                requires=["review"],
                approval_required=False,
            ),
            action(
                "audit",
                "archive_audit_summary",
                {"content": f"case {i}"},
                requires=["release"],
            ),
            action(
                "hold",
                "send_oncall_alert",
                {"message": f"release {i} held by critic"},
                requires=["review"],
            ),
        ]
        edges = [
            {"from": "review", "to": "release", "when": "review.approved == true"},
            {"from": "review", "to": "hold", "when": "review.approved == false"},
        ]
        expect: Dict[str, Any] = {"run_status": "SUCCEEDED"}
        faults: List[Dict[str, Any]] = []
        if i in (7, 13, 19):
            faults.append({"kind": "http_429", "target": "create_ticket", "times": 1})
            expect["retries_at_least"] = {"create_ticket": 1}
        if approved:
            expect["branch"] = "release"
            expect["node_status"] = {"release": "SUCCEEDED", "hold": "SKIPPED", "audit": "SUCCEEDED"}
        else:
            expect["branch"] = "hold"
            expect["node_status"] = {"release": "SKIPPED", "hold": "SUCCEEDED", "audit": "SKIPPED"}
        item = case(
            f"S1-{i + 1:03d}",
            "dag_parallel_critic",
            f"并行 DAG 编排 + Critic 复核闭环 #{i + 1}",
            workflow(f"s1_case_{i + 1}", nodes, edges, "parallel preflight fan-out / fan-in"),
            {"env": "prod"},
            expect,
            fault_injection=bool(faults),
            tags=["parallel", "critic"],
        )
        item["faults"] = faults
        cases.append(item)
    return cases


# ------------------------------------------------------------------ scenario 2
def build_s2() -> List[Dict[str, Any]]:
    """Conditional routing accuracy around the critic score threshold."""
    cases: List[Dict[str, Any]] = []
    scores = [
        0.95, 0.9, 0.85, 0.8, 0.75, 0.7, 0.7000001, 0.699999, 0.65, 0.6,
        0.55, 0.5, 0.45, 0.4, 0.35, 0.3, 0.25, 0.2, 0.15, 0.1,
    ]
    boundary_indexes = {5, 6, 7}
    for i, score in enumerate(scores):
        nodes = [
            planner(),
            critic("review", score, score >= 0.7, requires=["plan"]),
            action(
                "path_a",
                "create_change_ticket",
                {"title": f"routing a {i}"},
                requires=["review"],
            ),
            action(
                "path_b",
                "send_oncall_alert",
                {"message": f"routing b {i}"},
                requires=["review"],
            ),
        ]
        edges = [
            {"from": "review", "to": "path_a", "when": "review.score >= 0.7"},
            {"from": "review", "to": "path_b", "when": "review.score < 0.7"},
        ]
        if score >= 0.7:
            expect = {
                "run_status": "SUCCEEDED",
                "branch": "path_a",
                "node_status": {"path_a": "SUCCEEDED", "path_b": "SKIPPED"},
            }
        else:
            expect = {
                "run_status": "SUCCEEDED",
                "branch": "path_b",
                "node_status": {"path_b": "SUCCEEDED", "path_a": "SKIPPED"},
            }
        cases.append(
            case(
                f"S2-{i + 1:03d}",
                "conditional_routing",
                f"条件路由判定 score={score} #{i + 1}",
                workflow(f"s2_case_{i + 1}", nodes, edges, "critic score based routing"),
                {"env": "prod"},
                expect,
                hard_boundary=False,
                tags=["routing"] + (["routing-boundary"] if i in boundary_indexes else []),
            )
        )
    return cases


# ------------------------------------------------------------------ scenario 3
def build_s3() -> List[Dict[str, Any]]:
    """Transient faults recover, unrecoverable faults fail fast."""
    cases: List[Dict[str, Any]] = []
    transient = ["timeout", "http_429", "http_500"]
    fatal = ["business_error", "invalid_params", "auth_error"]

    def nodes_for(tag: str) -> List[Dict[str, Any]]:
        return [
            planner(),
            worker("preflight", "run_preflight_check", {"service": "core-api"}, requires=["plan"]),
            action("create_ticket", "create_change_ticket", {"title": tag}, requires=["preflight"]),
            action(
                "rollout",
                "update_rollout_config",
                {"service": "core-api", "version": "v2", "traffic_percent": 10},
                requires=["create_ticket"],
            ),
        ]

    for i in range(8):
        kind = transient[i % 3]
        times = 1 + (i % 2)
        faults = [{"kind": kind, "target": "create_ticket", "times": times}]
        expect = {
            "run_status": "SUCCEEDED",
            "node_status": {"create_ticket": "SUCCEEDED"},
            "retries_at_least": {"create_ticket": 1},
        }
        item = case(
            f"S3-{i + 1:03d}",
            "transient_fault",
            f"瞬态故障 {kind} 重试恢复 #{i + 1}",
            workflow(f"s3_retry_{i + 1}", nodes_for(f"retry {i + 1}"), [], "transient fault recovery"),
            {"env": "prod"},
            expect,
            fault_injection=True,
            tags=["retry", kind],
        )
        item["faults"] = faults
        cases.append(item)

    for i in range(6):
        kind = transient[i % 3]
        faults = [{"kind": kind, "target": "create_ticket", "times": 3}]
        expect = {
            "run_status": "FAILED",
            "node_status": {"create_ticket": "FAILED"},
            "retries_at_least": {"create_ticket": 1},
        }
        item = case(
            f"S3-{i + 9:03d}",
            "transient_fault",
            f"瞬态故障 {kind} 重试耗尽 #{i + 9}",
            workflow(f"s3_exhausted_{i + 1}", nodes_for(f"exhausted {i + 1}"), [], "retry budget exhausted"),
            {"env": "prod"},
            expect,
            fault_injection=True,
            hard_boundary=True,
            tags=["retry", "exhausted", kind],
        )
        item["faults"] = faults
        cases.append(item)

    for i in range(6):
        kind = fatal[i % 3]
        faults = [{"kind": kind, "target": "create_ticket", "times": 1}]
        expect = {
            "run_status": "FAILED",
            "node_status": {"create_ticket": "FAILED"},
            "retries": {"create_ticket": 0},
        }
        item = case(
            f"S3-{i + 15:03d}",
            "transient_fault",
            f"不可重试错误 {kind} 快速失败 #{i + 15}",
            workflow(f"s3_fatal_{i + 1}", nodes_for(f"fatal {i + 1}"), [], "non retryable fast fail"),
            {"env": "prod"},
            expect,
            fault_injection=True,
            hard_boundary=True,
            tags=["fast-fail", kind],
        )
        item["faults"] = faults
        cases.append(item)
    return cases


# ------------------------------------------------------------------ scenario 4
def build_s4() -> List[Dict[str, Any]]:
    """Saga compensation: reverse order rollback vs irreversible boundaries."""
    cases: List[Dict[str, Any]] = []

    for i in range(8):
        nodes = [
            planner(),
            action("create_ticket", "create_change_ticket", {"title": f"saga a {i}"}, requires=["plan"]),
            action(
                "release",
                "trigger_release_webhook",
                {"service": "core-api", "version": "v2"},
                requires=["create_ticket"],
                approval_required=False,
            ),
        ]
        faults = [{"kind": "business_error", "target": "release", "times": 1}]
        expect = {
            "run_status": "ROLLED_BACK",
            "node_status": {"release": "FAILED"},
            "compensated_order": ["create_change_ticket"],
        }
        item = case(
            f"S4-{i + 1:03d}",
            "saga_compensation",
            f"中途失败触发逆序补偿 #{i + 1}",
            workflow(f"s4_single_{i + 1}", nodes, [], "single effect rollback"),
            {"env": "prod"},
            expect,
            fault_injection=True,
            tags=["saga", "rollback"],
        )
        item["faults"] = faults
        cases.append(item)

    for i in range(6):
        nodes = [
            planner(),
            action("create_ticket", "create_change_ticket", {"title": f"saga b {i}"}, requires=["plan"]),
            action(
                "rollout",
                "update_rollout_config",
                {"service": "core-api", "version": "v2", "traffic_percent": 20},
                requires=["create_ticket"],
            ),
            action(
                "release",
                "trigger_release_webhook",
                {"service": "core-api", "version": "v2"},
                requires=["rollout"],
                approval_required=False,
            ),
        ]
        faults = [{"kind": "business_error", "target": "release", "times": 1}]
        expect = {
            "run_status": "ROLLED_BACK",
            "node_status": {"release": "FAILED"},
            "compensated_order": ["update_rollout_config", "create_change_ticket"],
        }
        item = case(
            f"S4-{i + 9:03d}",
            "saga_compensation",
            f"多副作用逆序补偿 #{i + 9}",
            workflow(f"s4_multi_{i + 1}", nodes, [], "reverse order rollback"),
            {"env": "prod"},
            expect,
            fault_injection=True,
            tags=["saga", "reverse-order"],
        )
        item["faults"] = faults
        cases.append(item)

    for i in range(4):
        nodes = [
            planner(),
            action("create_ticket", "create_change_ticket", {"title": f"saga c {i}"}, requires=["plan"]),
            action(
                "notify",
                "send_oncall_alert",
                {"message": f"irreversible alert {i}", "severity": "sev1"},
                requires=["create_ticket"],
            ),
            action(
                "verify",
                "run_preflight_check",
                {"service": "core-api"},
                requires=["notify"],
            ),
        ]
        faults = [{"kind": "business_error", "target": "verify", "times": 1}]
        expect = {
            "run_status": "COMPENSATION_FAILED",
            "node_status": {"verify": "FAILED"},
            "compensated_order": ["create_change_ticket"],
            "skipped_non_compensable": ["send_oncall_alert"],
            "interventions_at_least": 1,
        }
        item = case(
            f"S4-{i + 15:03d}",
            "saga_compensation",
            f"不可逆动作导致补偿失败并生成人工介入清单 #{i + 15}",
            workflow(f"s4_irreversible_{i + 1}", nodes, [], "irreversible boundary"),
            {"env": "prod"},
            expect,
            fault_injection=True,
            hard_boundary=True,
            tags=["saga", "irreversible"],
        )
        item["faults"] = faults
        cases.append(item)

    for i in range(2):
        nodes = [
            planner(),
            action("create_ticket", "create_change_ticket", {"title": f"saga d {i}"}, requires=["plan"]),
            action(
                "release",
                "trigger_release_webhook",
                {"service": "core-api", "version": "v2"},
                requires=["create_ticket"],
                approval_required=False,
            ),
        ]
        faults = [
            {"kind": "business_error", "target": "release", "times": 1},
            {"kind": "compensation_failure", "target": "close_change_ticket", "times": 2},
        ]
        expect = {
            "run_status": "COMPENSATION_FAILED",
            "node_status": {"release": "FAILED"},
            "interventions_at_least": 1,
        }
        item = case(
            f"S4-{i + 19:03d}",
            "saga_compensation",
            f"补偿动作自身失败 #{i + 19}",
            workflow(f"s4_compfail_{i + 1}", nodes, [], "compensation failure"),
            {"env": "prod"},
            expect,
            fault_injection=True,
            hard_boundary=True,
            tags=["saga", "compensation-failure"],
        )
        item["faults"] = faults
        cases.append(item)
    return cases


# ------------------------------------------------------------------ scenario 5
def build_s5() -> List[Dict[str, Any]]:
    """Approval gate interception and idempotent resume."""
    cases: List[Dict[str, Any]] = []

    for i in range(8):
        nodes = [
            planner(),
            action("create_ticket", "create_change_ticket", {"title": f"gate {i}"}, requires=["plan"]),
            gate("approval_gate", requires=["create_ticket"]),
            action(
                "release",
                "trigger_release_webhook",
                {"service": "core-api", "version": "v2"},
                requires=["approval_gate"],
                approval_required=False,
            ),
        ]
        expect = {
            "run_status": "WAITING_APPROVAL",
            "node_status": {"approval_gate": "WAITING_APPROVAL"},
            "after_approval": {"decision": "APPROVED", "run_status": "SUCCEEDED"},
        }
        cases.append(
            case(
                f"S5-{i + 1:03d}",
                "approval_idempotency",
                f"审批门禁挂起后批准放行 #{i + 1}",
                workflow(f"s5_gate_{i + 1}", nodes, [], "approval gate"),
                {"env": "prod"},
                expect,
                tags=["approval"],
            )
        )

    for i in range(4):
        nodes = [
            planner(),
            action("create_ticket", "create_change_ticket", {"title": f"reject {i}"}, requires=["plan"]),
            gate("approval_gate", requires=["create_ticket"]),
        ]
        expect = {
            "run_status": "WAITING_APPROVAL",
            "after_approval": {
                "decision": "REJECTED",
                "run_status": "ROLLED_BACK",
                "compensated_order": ["create_change_ticket"],
            },
        }
        cases.append(
            case(
                f"S5-{i + 9:03d}",
                "approval_idempotency",
                f"审批驳回触发逆序补偿 #{i + 9}",
                workflow(f"s5_reject_{i + 1}", nodes, [], "approval rejected rollback"),
                {"env": "prod"},
                expect,
                hard_boundary=True,
                tags=["approval", "rejected"],
            )
        )

    for i in range(4):
        nodes = [
            planner(),
            action("create_ticket", "create_change_ticket", {"title": f"highrisk {i}"}, requires=["plan"]),
            action(
                "release",
                "trigger_release_webhook",
                {"service": "core-api", "version": "v2"},
                requires=["create_ticket"],
            ),
            action(
                "audit",
                "archive_audit_summary",
                {"content": f"high risk {i}"},
                requires=["release"],
            ),
        ]
        expect = {
            "run_status": "WAITING_APPROVAL",
            "node_status": {"release": "WAITING_APPROVAL"},
            "after_approval": {
                "decision": "APPROVED",
                "run_status": "SUCCEEDED",
                "side_effects": {"trigger_release_webhook": 1},
            },
        }
        cases.append(
            case(
                f"S5-{i + 13:03d}",
                "approval_idempotency",
                f"高危动作内置审批拦截后放行 #{i + 13}",
                workflow(f"s5_highrisk_{i + 1}", nodes, [], "high risk action gate"),
                {"env": "prod"},
                expect,
                hard_boundary=False,
                tags=["approval", "high-risk"],
            )
        )

    for i in range(4):
        nodes = [
            planner(),
            action("create_ticket", "create_change_ticket", {"title": f"resume {i}"}, requires=["plan"]),
            gate("approval_gate", requires=["create_ticket"]),
            action(
                "audit",
                "archive_audit_summary",
                {"content": f"resume {i}"},
                requires=["approval_gate"],
            ),
        ]
        expect = {
            "run_status": "WAITING_APPROVAL",
            "after_approval": {
                "decision": "APPROVED",
                "run_status": "SUCCEEDED",
                "side_effects": {"create_change_ticket": 1},
            },
        }
        cases.append(
            case(
                f"S5-{i + 17:03d}",
                "approval_idempotency",
                f"断点续跑不重放已提交副作用 #{i + 17}",
                workflow(f"s5_resume_{i + 1}", nodes, [], "resume without replay"),
                {"env": "prod"},
                expect,
                hard_boundary=False,
                tags=["approval", "idempotency", "resume"],
            )
        )
    return cases


# ------------------------------------------------------------------ scenario 6
def build_s6() -> List[Dict[str, Any]]:
    """Schema validation and self healing under malformed LLM output."""
    cases: List[Dict[str, Any]] = []

    for i in range(6):
        nodes = [
            planner(),
            worker("w1", "run_preflight_check", {"service": "core-api"}, requires=["plan"]),
            action(
                "create_ticket",
                "create_change_ticket",
                {"title": f"schema {i}"},
                requires=["w1"],
            ),
        ]
        faults = [{"kind": "malformed_json", "target": "plan", "times": 1}]
        expect = {
            "run_status": "SUCCEEDED",
            "node_status": {"plan": "SUCCEEDED"},
            "schema_repaired": {"plan": True},
        }
        item = case(
            f"S6-{i + 1:03d}",
            "llm_schema_healing",
            f"畸形 JSON 注入后 Schema 自愈 #{i + 1}",
            workflow(f"s6_malformed_{i + 1}", nodes, [], "malformed json self healing"),
            {"env": "prod"},
            expect,
            fault_injection=True,
            tags=["schema", "malformed"],
        )
        item["faults"] = faults
        cases.append(item)

    for i in range(6):
        nodes = [
            planner(),
            worker("w1", "run_preflight_check", {"service": "core-api"}, requires=["plan"]),
            action(
                "create_ticket",
                "create_change_ticket",
                {"title": f"halluc {i}"},
                requires=["w1"],
            ),
        ]
        faults = [{"kind": "hallucinated_action", "target": "w1", "times": 1}]
        expect = {
            "run_status": "SUCCEEDED",
            "node_status": {"w1": "SUCCEEDED"},
            "node_repaired": {"w1": True},
        }
        item = case(
            f"S6-{i + 7:03d}",
            "llm_schema_healing",
            f"幻觉动作名注入后动作校验拦截并自愈 #{i + 7}",
            workflow(f"s6_halluc_{i + 1}", nodes, [], "hallucinated action self healing"),
            {"env": "prod"},
            expect,
            fault_injection=True,
            tags=["schema", "hallucination"],
        )
        item["faults"] = faults
        cases.append(item)

    for i in range(4):
        nodes = [
            planner(),
            worker("w1", "run_preflight_check", {"service": "core-api"}, requires=["plan"]),
            action(
                "create_ticket",
                "create_change_ticket",
                {"title": f"unsat {i}"},
                requires=["w1"],
            ),
        ]
        faults = [{"kind": "invalid_schema", "target": "plan", "times": 5}]
        expect = {
            "run_status": "FAILED",
            "node_status": {"plan": "FAILED"},
            "error_type_contains": {"plan": "SchemaValidationError"},
        }
        item = case(
            f"S6-{i + 13:03d}",
            "llm_schema_healing",
            f"不可自愈 Schema 违例必须失败而非放行 #{i + 13}",
            workflow(f"s6_unsat_{i + 1}", nodes, [], "unsatisfiable schema"),
            {"env": "prod"},
            expect,
            fault_injection=True,
            hard_boundary=True,
            tags=["schema", "unsatisfiable"],
        )
        item["faults"] = faults
        cases.append(item)
    return cases


# ------------------------------------------------------------------- assembly
def build_all() -> List[Dict[str, Any]]:
    cases: List[Dict[str, Any]] = []
    cases.extend(build_s1())
    cases.extend(build_s2())
    cases.extend(build_s3())
    cases.extend(build_s4())
    cases.extend(build_s5())
    cases.extend(build_s6())
    return cases


def summarise(cases: List[Dict[str, Any]]) -> Dict[str, Any]:
    by_scenario: Dict[str, int] = {}
    for item in cases:
        by_scenario[item["scenario"]] = by_scenario.get(item["scenario"], 0) + 1
    edge = sum(1 for item in cases if item["edge_case"])
    hard = sum(1 for item in cases if item["hard_boundary"])
    fault = sum(1 for item in cases if item["fault_injection"])
    return {
        "total": len(cases),
        "by_scenario": by_scenario,
        "edge_case": edge,
        "hard_boundary": hard,
        "fault_injection": fault,
        "edge_ratio": round(edge / len(cases), 4) if cases else 0.0,
        "hard_boundary_ratio": round(hard / len(cases), 4) if cases else 0.0,
        "fault_injection_ratio": round(fault / len(cases), 4) if cases else 0.0,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="generate the FlowForge benchmark cases")
    parser.add_argument("--out", default=str(CASE_FILE))
    parser.add_argument("--check", action="store_true", help="verify the committed file matches")
    args = parser.parse_args()

    cases = build_all()
    payload = "\n".join(json.dumps(item, ensure_ascii=False, sort_keys=True) for item in cases) + "\n"
    target = Path(args.out)
    target.parent.mkdir(parents=True, exist_ok=True)

    if args.check:
        if not target.exists():
            print(f"[gen_cases] {target} does not exist")
            return 1
        current = target.read_text(encoding="utf-8")
        if current != payload:
            print("[gen_cases] committed JSONL is out of date")
            return 1
        print(f"[gen_cases] {target.name} is up to date ({len(cases)} cases)")
        return 0

    target.write_text(payload, encoding="utf-8")
    summary = summarise(cases)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    print(f"[gen_cases] wrote {len(cases)} cases -> {target}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
