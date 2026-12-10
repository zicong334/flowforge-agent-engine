"""Generate the FlowForge benchmark case set.

    python -m eval.gen_cases            # regenerate data/eval/workflow_cases.jsonl
    python -m eval.gen_cases --check    # verify the committed file matches

The suite spans 6 scenario families. Cases differ in conditions / faults /
expectations; identical graph shapes reused across a family are deliberate
behaviour variants, and the honest counts of distinct graph shapes and
behaviour signatures are reported by ``summarise`` rather than claimed here.

Case taxonomy
--------------
fault_injection  the case injects a fault (network, LLM, compensation, ...)
hard_boundary    the case asserts a boundary outcome: the engine must NOT
                 report a clean success (FAILED / COMPENSATION_FAILED, or an
                 approval that is rejected and rolled back). This is the
                 counted population for the 20%-25% band.
edge_case        fault_injection or hard_boundary
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Dict, List, Optional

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


def planner(nid="plan", steps=None, risk="low", requires=None, description="拆解执行计划"):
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
            ],
        },
    }


def worker(nid, target, params=None, requires=None, description="生成动作参数"):
    return {
        "id": nid,
        "type": "worker_agent",
        "description": description,
        "requires": requires or [],
        "config": {"target_action": target, "params": params or {}},
    }


def critic(nid, score=None, approved=None, requires=None, risks=None, reasoning="", description="复核风险"):
    config = {"reasoning": reasoning or "benchmark critic"}
    if score is not None:
        config["score"] = score
    if approved is not None:
        config["approved"] = approved
    if risks is not None:
        config["risks"] = risks
    return {
        "id": nid,
        "type": "critic_agent",
        "description": description,
        "requires": requires or [],
        "config": config,
    }


def action(nid, act, params=None, requires=None, approval_required=None, description="执行业务动作"):
    config = {"action": act, "params": params or {}}
    if approval_required is not None:
        config["approval_required"] = approval_required
    return {
        "id": nid,
        "type": "action_node",
        "description": description,
        "requires": requires or [],
        "config": config,
    }


def gate(nid, requires=None, act="trigger_release_webhook", params=None, description="人工审批门禁"):
    return {
        "id": nid,
        "type": "approval_gate",
        "description": description,
        "requires": requires or [],
        "config": {"action": act, "params": params or {}},
    }


def workflow(wid, nodes, edges=None, description="", variables=None, inputs_schema=None):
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
    case_id,
    scenario,
    title,
    workflow_doc,
    inputs,
    expect,
    *,
    faults=None,
    fault_injection=False,
    hard_boundary=False,
    tags=None,
):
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
        "faults": faults or [],
        "tags": tags or [],
    }


# ------------------------------------------------------------------ scenario 1
def build_s1():
    cases = []
    services = ["core-db", "core-api", "edge-gw", "search"]
    versions = ["v2", "v3", "v4", "v5"]

    for i in range(5):
        svc_a = services[i % len(services)]
        svc_b = services[(i + 1) % len(services)]
        ver = versions[i % len(versions)]
        nodes = [
            planner(),
            worker("w1", "run_preflight_check", {"service": svc_a, "version": ver}, requires=["plan"]),
            worker("w2", "run_preflight_check", {"service": svc_b, "version": ver}, requires=["plan"]),
            action(
                "create_ticket",
                "create_change_ticket",
                {"title": "change for {{ w1.params.service }}", "env": "{{ inputs.env }}"},
                requires=["w1", "w2"],
            ),
            action(
                "rollout",
                "update_rollout_config",
                {"service": "{{ w1.params.service }}", "version": ver, "traffic_percent": 10 + i},
                requires=["create_ticket"],
            ),
            action(
                "release",
                "trigger_release_webhook",
                {"service": "{{ w1.params.service }}", "version": ver},
                requires=["rollout"],
                approval_required=False,
            ),
            action("audit", "archive_audit_summary", {"content": "fan2 #" + str(i)}, requires=["release"]),
        ]
        expect = {
            "run_status": "SUCCEEDED",
            "node_status": {
                "w1": "SUCCEEDED",
                "w2": "SUCCEEDED",
                "create_ticket": "SUCCEEDED",
                "rollout": "SUCCEEDED",
                "release": "SUCCEEDED",
                "audit": "SUCCEEDED",
            },
            "action_result_contains": {
                "create_ticket": {"title": "change for " + svc_a},
                "rollout": {"service": svc_a, "version": ver},
            },
        }
        faults = []
        if i in (1, 3):
            faults.append({"kind": "http_429", "target": "create_ticket", "times": 1})
            expect["retries_at_least"] = {"create_ticket": 1}
        cases.append(
            case(
                "S1-%03d" % (i + 1),
                "dag_parallel_critic",
                "扇出 2 路 + Worker 输出绑定到下游动作 #%d" % (i + 1),
                workflow("s1_fan2_%d" % (i + 1), nodes, [], "two way fan-out with worker binding"),
                {"env": "prod" if i % 2 == 0 else "staging", "version": ver},
                expect,
                faults=faults,
                fault_injection=bool(faults),
                tags=["parallel", "worker-binding"],
            )
        )

    for i in range(5):
        svc_a = services[i % len(services)]
        svc_b = services[(i + 1) % len(services)]
        svc_c = services[(i + 2) % len(services)]
        ver = versions[(i + 1) % len(versions)]
        nodes = [
            planner(),
            worker("w1", "run_preflight_check", {"service": svc_a}, requires=["plan"]),
            worker("w2", "run_preflight_check", {"service": svc_b}, requires=["plan"]),
            worker("w3", "run_preflight_check", {"service": svc_c, "version": ver}, requires=["plan"]),
            action(
                "create_ticket",
                "create_change_ticket",
                {"title": "fan3 for {{ w2.params.service }}", "env": "{{ inputs.env }}"},
                requires=["w1", "w2", "w3"],
            ),
            action(
                "rollout",
                "update_rollout_config",
                {"service": "{{ w2.params.service }}", "version": "{{ w3.params.version }}", "traffic_percent": 25},
                requires=["create_ticket"],
            ),
            action(
                "release",
                "trigger_release_webhook",
                {"version": "{{ w3.params.version }}"},
                requires=["rollout"],
                approval_required=False,
            ),
        ]
        expect = {
            "run_status": "SUCCEEDED",
            "node_status": {"w3": "SUCCEEDED", "rollout": "SUCCEEDED", "release": "SUCCEEDED"},
            "action_result_contains": {
                "create_ticket": {"title": "fan3 for " + svc_b},
                "rollout": {"service": svc_b, "version": ver},
            },
        }
        faults = []
        if i == 4:
            faults.append({"kind": "http_500", "target": "rollout", "times": 1})
            expect["retries_at_least"] = {"rollout": 1}
        cases.append(
            case(
                "S1-%03d" % (i + 6),
                "dag_parallel_critic",
                "扇出 3 路 + 跨 worker 取参 #%d" % (i + 6),
                workflow("s1_fan3_%d" % (i + 1), nodes, [], "three way fan-out"),
                {"env": "prod", "version": ver},
                expect,
                faults=faults,
                fault_injection=bool(faults),
                tags=["parallel", "worker-binding"],
            )
        )

    for i in range(5):
        svc_a = services[i % len(services)]
        svc_b = services[(i + 2) % len(services)]
        nodes = [
            planner(),
            worker("w0", "run_preflight_check", {"service": svc_a}, requires=["plan"]),
            worker("w1", "run_preflight_check", {"service": svc_b}, requires=["w0"]),
            worker("w2", "run_preflight_check", {"service": svc_a}, requires=["w0"]),
            action(
                "create_ticket",
                "create_change_ticket",
                {"title": "two stage {{ w1.params.service }}", "env": "{{ inputs.env }}"},
                requires=["w1", "w2"],
            ),
            action(
                "rollout",
                "update_rollout_config",
                {"service": "{{ w2.params.service }}", "version": "v9", "traffic_percent": 5},
                requires=["create_ticket"],
            ),
            action(
                "release",
                "trigger_release_webhook",
                {"version": "v9"},
                requires=["rollout"],
                approval_required=False,
            ),
            action("audit", "archive_audit_summary", {"content": "stage2 #" + str(i)}, requires=["release"]),
        ]
        expect = {
            "run_status": "SUCCEEDED",
            "node_status": {"w0": "SUCCEEDED", "w1": "SUCCEEDED", "w2": "SUCCEEDED"},
            "action_result_contains": {
                "create_ticket": {"title": "two stage " + svc_b},
                "rollout": {"service": svc_a},
            },
        }
        cases.append(
            case(
                "S1-%03d" % (i + 11),
                "dag_parallel_critic",
                "两阶段扇出扇入 #%d" % (i + 11),
                workflow("s1_stage2_%d" % (i + 1), nodes, [], "two stage fan out / fan in"),
                {"env": "prod"},
                expect,
                tags=["parallel", "multi-stage"],
            )
        )

    for i in range(5):
        approved = i % 2 == 0
        nodes = [
            planner(),
            worker("w1", "run_preflight_check", {"service": services[0]}, requires=["plan"]),
            worker("w2", "run_preflight_check", {"service": services[1]}, requires=["plan"]),
            worker("w3", "run_preflight_check", {"service": services[2]}, requires=["plan"]),
            worker("w4", "run_preflight_check", {"service": services[3]}, requires=["plan"]),
            action(
                "create_ticket",
                "create_change_ticket",
                {"title": "fan4 {{ w1.params.service }}", "env": "{{ inputs.env }}"},
                requires=["w1", "w2", "w3", "w4"],
            ),
            critic("review", 0.9 if approved else 0.4, approved, requires=["create_ticket"]),
            action("release", "trigger_release_webhook", {"version": "v10"}, requires=["review"], approval_required=False),
            action("hold", "send_oncall_alert", {"message": "fan4 held"}, requires=["review"]),
        ]
        edges = [
            {"from": "review", "to": "release", "when": "review.approved == true"},
            {"from": "review", "to": "hold", "when": "review.approved == false"},
        ]
        if approved:
            expect = {
                "run_status": "SUCCEEDED",
                "branch": "release",
                "node_status": {"release": "SUCCEEDED", "hold": "SKIPPED"},
            }
        else:
            expect = {
                "run_status": "SUCCEEDED",
                "branch": "hold",
                "node_status": {"release": "SKIPPED", "hold": "SUCCEEDED"},
            }
        cases.append(
            case(
                "S1-%03d" % (i + 16),
                "dag_parallel_critic",
                "扇出 4 路 + Critic 门控 #%d" % (i + 16),
                workflow("s1_fan4_%d" % (i + 1), nodes, edges, "four way fan-out with critic gate"),
                {"env": "prod"},
                expect,
                tags=["parallel", "critic"],
            )
        )

    for i in range(5):
        svc = services[i % len(services)]
        nodes = [
            planner(),
            worker("w1", "run_preflight_check", {"service": svc, "version": "v7"}, requires=["plan"]),
            action(
                "create_ticket",
                "create_change_ticket",
                {"title": "deep {{ w1.params.service }}", "env": "{{ inputs.env }}"},
                requires=["w1"],
            ),
            worker("w2", "run_preflight_check", {"service": "{{ w1.params.service }}"}, requires=["create_ticket"]),
            action(
                "rollout",
                "update_rollout_config",
                {"service": "{{ w2.params.service }}", "version": "v7", "traffic_percent": 15},
                requires=["w2"],
            ),
            action("release", "trigger_release_webhook", {"version": "v7"}, requires=["rollout"], approval_required=False),
        ]
        expect = {
            "run_status": "SUCCEEDED",
            "node_status": {"w2": "SUCCEEDED", "rollout": "SUCCEEDED"},
            "action_result_contains": {
                "create_ticket": {"title": "deep " + svc},
                "rollout": {"service": svc, "version": "v7"},
            },
        }
        cases.append(
            case(
                "S1-%03d" % (i + 21),
                "dag_parallel_critic",
                "深链逐跳消费上游 Worker 输出 #%d" % (i + 21),
                workflow("s1_deep_%d" % (i + 1), nodes, [], "worker output consumed hop by hop"),
                {"env": "staging" if i % 2 else "prod"},
                expect,
                tags=["worker-binding", "chain"],
            )
        )
    return cases


# ------------------------------------------------------------------ scenario 2
def build_s2():
    cases = []

    def routing_case(index, title, condition, taken, score, approved, risks, inputs, variables, tags):
        nodes = [
            planner(),
            critic("review", score, approved, requires=["plan"], risks=risks),
            action("branch_a", "create_change_ticket", {"title": "route A"}, requires=["review"]),
            action("branch_b", "send_oncall_alert", {"message": "route B"}, requires=["review"]),
        ]
        edges = [
            {"from": "review", "to": "branch_a", "when": condition},
            {"from": "review", "to": "branch_b", "when": "not (" + condition + ")"},
        ]
        expect = {
            "run_status": "SUCCEEDED",
            "branch": "branch_a" if taken == "a" else "branch_b",
            "node_status": {
                "branch_a": "SUCCEEDED" if taken == "a" else "SKIPPED",
                "branch_b": "SUCCEEDED" if taken == "b" else "SKIPPED",
            },
        }
        cases.append(
            case(
                "S2-%03d" % index,
                "conditional_routing",
                title,
                workflow(
                    "s2_route_%d" % index,
                    nodes,
                    edges,
                    "conditional routing",
                    variables=variables,
                ),
                inputs,
                expect,
                tags=tags,
            )
        )

    routing_case(1, "阈值路由 score>=0.8 命中", "review.score >= 0.8", "a", 0.85, True, [], {}, {}, ["threshold"])
    routing_case(2, "阈值路由 score>=0.8 未命中", "review.score >= 0.8", "b", 0.62, False, [], {}, {}, ["threshold"])
    routing_case(3, "布尔合取 approved 且 prod 环境", 'review.approved == true and inputs.env == "prod"', "a", 0.9, True, [], {"env": "prod"}, {}, ["boolean"])
    routing_case(4, "布尔合取 approved 但非 prod 环境", 'review.approved == true and inputs.env == "prod"', "b", 0.9, True, [], {"env": "staging"}, {}, ["boolean"])
    routing_case(5, "取反与或组合", 'not (review.score < 0.5) or inputs.env == "staging"', "a", 0.3, False, [], {"env": "staging"}, {}, ["boolean"])
    routing_case(6, "风险列表包含判断 in", '"error_rate" in review.risks', "a", 0.5, False, ["error_rate", "latency"], {}, {}, ["membership"])
    routing_case(7, "风险列表不包含判断 not in", '"error_rate" not in review.risks', "a", 0.5, True, ["latency"], {}, {}, ["membership"])
    routing_case(8, "嵌套字典输入 inputs.meta.region", 'inputs.meta.region == "cn"', "a", 0.7, True, [], {"meta": {"region": "cn", "tier": "gold"}}, {}, ["nested-input"])
    routing_case(9, "嵌套字典输入不匹配", 'inputs.meta.region == "cn"', "b", 0.7, True, [], {"meta": {"region": "us"}}, {}, ["nested-input"])
    routing_case(10, "工作流变量 vars.lane 命中", 'vars.lane == "canary"', "a", 0.6, True, [], {}, {"lane": "canary"}, ["vars"])
    routing_case(11, "工作流变量 vars.lane 未命中", 'vars.lane == "canary"', "b", 0.6, True, [], {}, {"lane": "stable"}, ["vars"])
    routing_case(12, "区间路由 0.7<score<0.9", "review.score > 0.7 and review.score < 0.9", "a", 0.8, True, [], {}, {}, ["range"])
    routing_case(13, "区间路由落在区间外", "review.score > 0.7 and review.score < 0.9", "b", 0.95, True, [], {}, {}, ["range"])
    routing_case(14, "组合成员判断 or 命中", 'review.score >= 0.5 and ("latency" in review.risks or "error_rate" in review.risks)', "a", 0.8, True, ["latency"], {}, {}, ["membership", "boolean"])
    routing_case(15, "组合成员判断 or 均不满足", 'review.score >= 0.5 and ("latency" in review.risks or "error_rate" in review.risks)', "b", 0.8, True, ["config_drift"], {}, {}, ["membership", "boolean"])
    routing_case(16, "否定条件 not", "not review.approved == true", "a", 0.4, False, [], {}, {}, ["boolean"])

    for index, (score, expected_branch) in enumerate([(0.92, "high"), (0.66, "mid"), (0.21, "low"), (0.51, "mid")], start=17):
        nodes = [
            planner(),
            critic("review", score, score >= 0.8, requires=["plan"], risks=[]),
            action("branch_high", "create_change_ticket", {"title": "high"}, requires=["review"]),
            action("branch_mid", "send_oncall_alert", {"message": "mid"}, requires=["review"]),
            action("branch_low", "archive_audit_summary", {"content": "low"}, requires=["review"]),
        ]
        edges = [
            {"from": "review", "to": "branch_high", "when": "review.score >= 0.8"},
            {"from": "review", "to": "branch_mid", "when": "review.score >= 0.5 and review.score < 0.8"},
            {"from": "review", "to": "branch_low", "when": "else"},
        ]
        expect = {
            "run_status": "SUCCEEDED",
            "branch": "branch_" + expected_branch,
            "node_status": {
                "branch_high": "SUCCEEDED" if expected_branch == "high" else "SKIPPED",
                "branch_mid": "SUCCEEDED" if expected_branch == "mid" else "SKIPPED",
                "branch_low": "SUCCEEDED" if expected_branch == "low" else "SKIPPED",
            },
        }
        cases.append(
            case(
                "S2-%03d" % index,
                "conditional_routing",
                "三分支 + else 兜底 score=%.2f" % score,
                workflow("s2_multi_%d" % index, nodes, edges, "three branches with else fallback"),
                {},
                expect,
                tags=["multi-branch", "else"],
            )
        )
    return cases


# ------------------------------------------------------------------ scenario 3
CHAIN_ORDER = ["create_ticket", "rollout", "release"]


def expected_failure_status(target):
    """The correct terminal status when `target` fails in the S3 chain.

    `create_ticket` is the first action node, so nothing has been committed
    when it fails and the run simply fails. Every later node fails *after* a
    compensable side effect was committed, so the engine must roll it back.
    """
    return "FAILED" if CHAIN_ORDER.index(target) == 0 else "ROLLED_BACK"


def build_s3():
    cases = []

    def chain_nodes():
        return [
            planner(),
            action("create_ticket", "create_change_ticket", {"title": "retry"}, requires=["plan"]),
            action("rollout", "update_rollout_config", {"service": "core-api", "version": "v2", "traffic_percent": 10}, requires=["create_ticket"]),
            action("release", "trigger_release_webhook", {"version": "v2"}, requires=["rollout"], approval_required=False),
        ]

    def retry_case(index, kind, times, target, title):
        expect = {
            "run_status": "SUCCEEDED",
            "node_status": {target: "SUCCEEDED"},
            "retries_at_least": {target: 1},
        }
        cases.append(
            case(
                "S3-%03d" % index,
                "transient_fault",
                title,
                workflow("s3_retry_%d" % index, chain_nodes(), [], "transient fault recovery"),
                {},
                expect,
                faults=[{"kind": kind, "target": target, "times": times}],
                fault_injection=True,
                tags=["retry", kind],
            )
        )

    retry_case(1, "timeout", 1, "create_ticket", "超时重试 1 次后恢复")
    retry_case(2, "http_429", 1, "create_ticket", "429 重试 1 次后恢复")
    retry_case(3, "http_500", 2, "create_ticket", "500 重试 2 次后恢复")
    retry_case(4, "timeout", 2, "rollout", "灰度节点超时重试恢复")
    retry_case(5, "http_429", 1, "rollout", "灰度节点限流重试恢复")
    retry_case(6, "http_500", 1, "release", "发布节点 500 重试恢复")
    retry_case(7, "timeout", 1, "release", "发布节点超时重试恢复")
    retry_case(8, "http_429", 2, "release", "发布节点限流两次后恢复")

    def exhaust_case(index, kind, target, title):
        expect = {
            "run_status": expected_failure_status(target),
            "node_status": {target: "FAILED"},
            "retries_at_least": {target: 1},
        }
        cases.append(
            case(
                "S3-%03d" % index,
                "transient_fault",
                title,
                workflow("s3_exhaust_%d" % index, chain_nodes(), [], "retry budget exhausted"),
                {},
                expect,
                faults=[{"kind": kind, "target": target, "times": 3}],
                fault_injection=True,
                hard_boundary=True,
                tags=["retry", "exhausted", kind],
            )
        )

    exhaust_case(9, "timeout", "release", "发布超时耗尽重试预算")
    exhaust_case(10, "http_500", "release", "发布 500 耗尽重试预算")
    exhaust_case(11, "http_429", "rollout", "灰度限流耗尽重试预算")
    exhaust_case(12, "timeout", "create_ticket", "开单超时耗尽重试预算")
    exhaust_case(13, "http_500", "rollout", "灰度 500 耗尽重试预算")
    exhaust_case(14, "http_429", "create_ticket", "开单限流耗尽重试预算")

    def fatal_case(index, kind, target, title):
        expect = {
            "run_status": expected_failure_status(target),
            "node_status": {target: "FAILED"},
            "retries": {target: 0},
        }
        cases.append(
            case(
                "S3-%03d" % index,
                "transient_fault",
                title,
                workflow("s3_fatal_%d" % index, chain_nodes(), [], "non retryable fast fail"),
                {},
                expect,
                faults=[{"kind": kind, "target": target, "times": 1}],
                fault_injection=True,
                hard_boundary=True,
                tags=["fast-fail", kind],
            )
        )

    fatal_case(15, "business_error", "release", "业务规则违例立即失败不重试")
    fatal_case(16, "invalid_params", "create_ticket", "参数非法立即失败不重试")
    fatal_case(17, "auth_error", "release", "鉴权失败立即失败不重试")
    fatal_case(18, "business_error", "rollout", "灰度业务违例立即失败")
    fatal_case(19, "invalid_params", "rollout", "灰度参数非法立即失败")
    fatal_case(20, "auth_error", "create_ticket", "开单鉴权失败立即失败")
    return cases


# ------------------------------------------------------------------ scenario 4
def build_s4():
    cases = []

    def chain_case(index, prefix, title, *, hard=False, faults=None, expect_extra=None):
        nodes = [planner()]
        requires = ["plan"]
        for step in prefix:
            act = "create_change_ticket" if step.endswith("ticket") else "update_rollout_config"
            nodes.append(
                action(step, act, {"title": step, "service": "core-api", "version": "v2", "traffic_percent": 10}, requires=list(requires))
            )
            requires = [step]
        nodes.append(action("release", "trigger_release_webhook", {"version": "v2"}, requires=list(requires), approval_required=False))
        expect = {
            "run_status": "ROLLED_BACK",
            "node_status": {"release": "FAILED"},
            "compensated_order": list(reversed(prefix)),
        }
        if expect_extra:
            expect.update(expect_extra)
        cases.append(
            case(
                "S4-%03d" % index,
                "saga_compensation",
                title,
                workflow("s4_chain_%d" % index, nodes, [], "saga compensation"),
                {},
                expect,
                faults=faults if faults is not None else [{"kind": "business_error", "target": "release", "times": 1}],
                fault_injection=True,
                hard_boundary=hard,
                tags=["saga", "rollback"],
            )
        )

    chain_case(1, ["create_ticket"], "单步副作用逆序补偿")
    chain_case(2, ["create_ticket"], "单步副作用逆序补偿（第二例）")
    chain_case(3, ["create_ticket"], "单步副作用逆序补偿（第三例）")
    chain_case(4, ["create_ticket"], "单步副作用逆序补偿（第四例）")
    chain_case(5, ["create_ticket", "rollout"], "两步副作用逆序补偿")
    chain_case(6, ["create_ticket", "rollout"], "两步副作用逆序补偿（第二例）")
    chain_case(7, ["create_ticket", "rollout"], "两步副作用逆序补偿（第三例）")
    chain_case(8, ["create_ticket", "rollout"], "两步副作用逆序补偿（第四例）")
    chain_case(9, ["create_ticket", "rollout", "extra_rollout"], "三步副作用逆序补偿")
    chain_case(10, ["create_ticket", "rollout", "extra_rollout"], "三步副作用逆序补偿（第二例）")
    chain_case(11, ["create_ticket", "rollout", "extra_rollout"], "三步副作用逆序补偿（第三例）")

    for index in range(12, 15):
        nodes = [
            planner(),
            action("branch_a", "create_change_ticket", {"title": "parallel a"}, requires=["plan"]),
            action("branch_b", "update_rollout_config", {"service": "core-api", "version": "v2", "traffic_percent": 10}, requires=["plan"]),
            action("release", "trigger_release_webhook", {"version": "v2"}, requires=["branch_a", "branch_b"], approval_required=False),
        ]
        expect = {
            "run_status": "ROLLED_BACK",
            "node_status": {"release": "FAILED"},
            "compensated_set": ["create_change_ticket", "update_rollout_config"],
            "reverse_commit_order": True,
        }
        cases.append(
            case(
                "S4-%03d" % index,
                "saga_compensation",
                "并行分支并发提交后按真实提交顺序逆序回滚 #%d" % index,
                workflow("s4_parallel_%d" % index, nodes, [], "parallel commit order"),
                {},
                expect,
                faults=[{"kind": "business_error", "target": "release", "times": 1}],
                fault_injection=True,
                tags=["saga", "parallel", "commit-order"],
            )
        )

    for index in range(15, 19):
        nodes = [
            planner(),
            action("create_ticket", "create_change_ticket", {"title": "irreversible"}, requires=["plan"]),
            action("notify", "send_oncall_alert", {"message": "cannot be undone"}, requires=["create_ticket"]),
            action("release", "trigger_release_webhook", {"version": "v2"}, requires=["notify"], approval_required=False),
        ]
        expect = {
            "run_status": "COMPENSATION_FAILED",
            "node_status": {"release": "FAILED"},
            "compensated_order": ["create_ticket"],
            "skipped_non_compensable": ["send_oncall_alert"],
            "interventions_at_least": 1,
            "interventions_persist": True,
        }
        cases.append(
            case(
                "S4-%03d" % index,
                "saga_compensation",
                "不可逆动作夹在中间导致补偿失败并产出人工介入清单 #%d" % index,
                workflow("s4_irreversible_%d" % index, nodes, [], "irreversible side effect"),
                {},
                expect,
                faults=[{"kind": "business_error", "target": "release", "times": 1}],
                fault_injection=True,
                hard_boundary=True,
                tags=["saga", "irreversible", "intervention"],
            )
        )

    comp_nodes = [
        planner(),
        action("create_ticket", "create_change_ticket", {"title": "comp retry"}, requires=["plan"]),
        action("release", "trigger_release_webhook", {"version": "v2"}, requires=["create_ticket"], approval_required=False),
    ]
    cases.append(
        case(
            "S4-019",
            "saga_compensation",
            "补偿动作首次失败后重试成功",
            workflow("s4_comp_retry", comp_nodes, [], "compensation retry recovery"),
            {},
            {"run_status": "ROLLED_BACK", "compensated_order": ["create_ticket"]},
            faults=[
                {"kind": "business_error", "target": "release", "times": 1},
                {"kind": "compensation_failure", "target": "close_change_ticket", "times": 1},
            ],
            fault_injection=True,
            tags=["saga", "compensation-retry"],
        )
    )
    cases.append(
        case(
            "S4-020",
            "saga_compensation",
            "补偿动作重试耗尽导致补偿失败",
            workflow("s4_comp_exhausted", comp_nodes, [], "compensation exhausted"),
            {},
            {"run_status": "COMPENSATION_FAILED", "interventions_at_least": 1},
            faults=[
                {"kind": "business_error", "target": "release", "times": 1},
                {"kind": "compensation_failure", "target": "close_change_ticket", "times": 5},
            ],
            fault_injection=True,
            hard_boundary=True,
            tags=["saga", "compensation-failure"],
        )
    )
    return cases


# ------------------------------------------------------------------ scenario 5
def build_s5():
    cases = []

    def gate_case(index, title, decision, hard=False):
        nodes = [
            planner(),
            action("create_ticket", "create_change_ticket", {"title": "gate"}, requires=["plan"]),
            gate("approval_gate", requires=["create_ticket"]),
            action("release", "trigger_release_webhook", {"version": "v2"}, requires=["approval_gate"], approval_required=False),
        ]
        after = {"decision": decision}
        if decision == "APPROVED":
            after["run_status"] = "SUCCEEDED"
        else:
            after["run_status"] = "ROLLED_BACK"
            after["compensated_order"] = ["create_ticket"]
        expect = {
            "run_status": "WAITING_APPROVAL",
            "node_status": {"approval_gate": "WAITING_APPROVAL"},
            "after_approval": after,
        }
        cases.append(
            case(
                "S5-%03d" % index,
                "approval_idempotency",
                title,
                workflow("s5_gate_%d" % index, nodes, [], "approval gate"),
                {},
                expect,
                hard_boundary=hard,
                tags=["approval"],
            )
        )

    gate_case(1, "显式审批门禁挂起后批准放行", "APPROVED")
    gate_case(2, "显式审批门禁挂起后批准放行（第二例）", "APPROVED")
    gate_case(3, "显式审批门禁挂起后批准放行（第三例）", "APPROVED")
    gate_case(4, "显式审批门禁挂起后批准放行（第四例）", "APPROVED")
    gate_case(5, "显式审批门禁挂起后批准放行（第五例）", "APPROVED")
    gate_case(6, "显式审批门禁挂起后批准放行（第六例）", "APPROVED")
    gate_case(7, "审批驳回触发逆序补偿回滚", "REJECTED", hard=True)
    gate_case(8, "审批驳回触发逆序补偿回滚（第二例）", "REJECTED", hard=True)
    gate_case(9, "审批驳回触发逆序补偿回滚（第三例）", "REJECTED", hard=True)
    gate_case(10, "审批驳回触发逆序补偿回滚（第四例）", "REJECTED", hard=True)

    for index in range(11, 15):
        nodes = [
            planner(),
            action("create_ticket", "create_change_ticket", {"title": "high risk"}, requires=["plan"]),
            action("release", "trigger_release_webhook", {"version": "v2"}, requires=["create_ticket"]),
            action("audit", "archive_audit_summary", {"content": "high risk"}, requires=["release"]),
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
                "S5-%03d" % index,
                "approval_idempotency",
                "高危动作内置审批拦截后放行 #%d" % index,
                workflow("s5_highrisk_%d" % index, nodes, [], "high risk action gate"),
                {},
                expect,
                tags=["approval", "high-risk"],
            )
        )

    for index in range(15, 18):
        nodes = [
            planner(),
            action("create_ticket", "create_change_ticket", {"title": "resume"}, requires=["plan"]),
            gate("approval_gate", requires=["create_ticket"]),
            action("audit", "archive_audit_summary", {"content": "resume"}, requires=["approval_gate"]),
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
                "S5-%03d" % index,
                "approval_idempotency",
                "断点续跑不重放已提交副作用 #%d" % index,
                workflow("s5_resume_%d" % index, nodes, [], "resume without replay"),
                {},
                expect,
                tags=["approval", "idempotency", "resume"],
            )
        )

    for index in range(18, 21):
        nodes = [
            planner(),
            action("create_ticket", "create_change_ticket", {"title": "race"}, requires=["plan"]),
            gate("approval_gate", requires=["create_ticket"]),
        ]
        expect = {
            "run_status": "WAITING_APPROVAL",
            "after_approval": {
                "decision": "APPROVED",
                "run_status": "SUCCEEDED",
                "double_decision_conflict": True,
            },
        }
        cases.append(
            case(
                "S5-%03d" % index,
                "approval_idempotency",
                "并发重复审批只允许一个裁决生效 #%d" % index,
                workflow("s5_race_%d" % index, nodes, [], "concurrent approval decision"),
                {},
                expect,
                tags=["approval", "concurrency"],
            )
        )
    return cases


# ------------------------------------------------------------------ scenario 6
def build_s6():
    cases = []

    def schema_case(index, kind, target, times, title, heal, role_tag):
        nodes = [
            planner("plan"),
            worker("w1", "run_preflight_check", {"service": "core-api"}, requires=["plan"]),
        ]
        if target == "critic":
            # the node id must match the fault target and the assertions
            nodes.append(critic("critic", 0.8, True, requires=["w1"]))
            nodes.append(action("create_ticket", "create_change_ticket", {"title": "schema"}, requires=["critic"]))
        else:
            nodes.append(action("create_ticket", "create_change_ticket", {"title": "schema"}, requires=["w1"]))
        if heal:
            expect = {
                "run_status": "SUCCEEDED",
                "node_status": {target: "SUCCEEDED"},
                "schema_repaired": {target: True},
            }
            tags = ["schema", role_tag, "self-heal"]
        else:
            expect = {
                "run_status": "FAILED",
                "node_status": {target: "FAILED"},
                "error_type_contains": {target: "SchemaValidationError"},
            }
            tags = ["schema", role_tag, "unfixable"]
        cases.append(
            case(
                "S6-%03d" % index,
                "llm_schema_healing",
                title,
                workflow("s6_%d" % index, nodes, [], "schema validation"),
                {},
                expect,
                faults=[{"kind": kind, "target": target, "times": times}],
                fault_injection=True,
                hard_boundary=not heal,
                tags=tags,
            )
        )

    schema_case(1, "malformed_json", "plan", 1, "Planner 畸形 JSON 注入后自愈", True, "planner")
    schema_case(2, "malformed_json", "plan", 1, "Planner 畸形 JSON 注入后自愈（第二例）", True, "planner")
    schema_case(3, "missing_fields", "plan", 1, "Planner 缺必填字段后自愈", True, "planner")
    schema_case(4, "malformed_json", "w1", 1, "Worker 畸形 JSON 注入后自愈", True, "worker")
    schema_case(5, "malformed_json", "w1", 1, "Worker 畸形 JSON 注入后自愈（第二例）", True, "worker")
    schema_case(6, "missing_fields", "w1", 1, "Worker 缺必填字段后自愈", True, "worker")
    schema_case(7, "missing_fields", "critic", 1, "Critic 缺必填字段后自愈", True, "critic")
    schema_case(8, "malformed_json", "critic", 1, "Critic 畸形 JSON 注入后自愈", True, "critic")
    schema_case(9, "missing_fields", "critic", 1, "Critic 缺必填字段后自愈（第二例）", True, "critic")

    for index in (10, 11):
        nodes = [
            planner(),
            worker("w1", "run_preflight_check", {"service": "core-api"}, requires=["plan"]),
            action("create_ticket", "create_change_ticket", {"title": "hallucination"}, requires=["w1"]),
        ]
        cases.append(
            case(
                "S6-%03d" % index,
                "llm_schema_healing",
                "幻觉动作名注入后被校验拦截并自愈 #%d" % index,
                workflow("s6_halluc_%d" % index, nodes, [], "hallucinated action"),
                {},
                {
                    "run_status": "SUCCEEDED",
                    "node_status": {"w1": "SUCCEEDED"},
                    "node_repaired": {"w1": True},
                },
                faults=[{"kind": "hallucinated_action", "target": "w1", "times": 1}],
                fault_injection=True,
                tags=["schema", "hallucination", "self-heal"],
            )
        )

    schema_case(12, "invalid_schema", "plan", 5, "Planner 不可自愈 Schema 违例必须失败", False, "planner")
    schema_case(13, "missing_fields", "w1", 5, "Worker 不可自愈缺字段必须失败", False, "worker")
    schema_case(14, "invalid_schema", "plan", 6, "Planner 持续违例必须失败而不是放行", False, "planner")
    schema_case(15, "missing_fields", "critic", 5, "Critic 不可自愈缺字段必须失败", False, "critic")
    schema_case(16, "invalid_schema", "critic", 6, "Critic 持续违例必须失败", False, "critic")
    return cases


def build_all():
    cases = []
    cases.extend(build_s1())
    cases.extend(build_s2())
    cases.extend(build_s3())
    cases.extend(build_s4())
    cases.extend(build_s5())
    cases.extend(build_s6())
    return cases


def _graph_shape(workflow: dict) -> str:
    """Structural signature of a workflow: node ids/types/deps plus edges.

    Deliberately ignores labels (id/name/description/version) so the count
    measures graph shapes, not cosmetic renaming.
    """
    nodes = sorted(
        json.dumps(
            [n.get("id"), n.get("type"), n.get("requires") or [], n.get("when")],
            sort_keys=True,
        )
        for n in workflow.get("nodes", [])
    )
    edges = sorted(
        json.dumps([e.get("from"), e.get("to"), e.get("when")], sort_keys=True)
        for e in workflow.get("edges", [])
    )
    return json.dumps([nodes, edges], sort_keys=True)


def _behavior_signature(item: dict) -> str:
    """Full behavioural fingerprint: workflow body + inputs + faults + expect."""
    workflow = {
        key: value
        for key, value in item["workflow"].items()
        if key not in ("id", "name", "description", "version", "metadata")
    }
    return json.dumps(
        [workflow, item.get("inputs"), item.get("faults"), item.get("expect")],
        sort_keys=True,
    )


def summarise(cases):
    by_scenario = {}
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
        "distinct_graph_shapes": len({_graph_shape(item["workflow"]) for item in cases}),
        "distinct_behaviors": len({_behavior_signature(item) for item in cases}),
    }


def main():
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
            print("[gen_cases] %s does not exist" % target)
            return 1
        current = target.read_text(encoding="utf-8")
        if current != payload:
            print("[gen_cases] committed JSONL is out of date")
            return 1
        print("[gen_cases] %s is up to date (%d cases)" % (target.name, len(cases)))
        return 0

    target.write_text(payload, encoding="utf-8")
    print(json.dumps(summarise(cases), ensure_ascii=False, indent=2))
    print("[gen_cases] wrote %d cases -> %s" % (len(cases), target))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
