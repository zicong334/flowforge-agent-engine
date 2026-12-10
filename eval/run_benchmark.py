"""Run the FlowForge workflow / guardrail benchmark.

    python -m eval.run_benchmark                     # offline (deterministic mock LLM)
    python -m eval.run_benchmark --real-llm          # stratified real-model batch
    python -m eval.run_benchmark --real-llm --real-llm-repeats 3 \
        --price-per-1m-tokens 0.14                   # 30x3 stability + cost batch
    python -m eval.run_benchmark --limit 20 --json   # subset, machine readable output

The report is written to docs/evaluation/benchmark_report.md and the machine
readable summary to docs/evaluation/benchmark_summary.json. The real model
batch writes benchmark_report_real_llm.md / benchmark_summary_real_llm.json.
With --real-llm-repeats N (requires --real-llm) the batch runs N times over
the same deterministic sample and the report gains a multi-round section:
k-of-N per-case stability, pass-rate mean/std, and the pooled LLM
self-generated error rate / repair-recovery rate (nodes with no injected
fault), plus a blended cost estimate from --price-per-1m-tokens.

Every assertion key used by data/eval/workflow_cases.jsonl must be handled
by check_expectations(): an unknown key is reported as a failure instead of
being silently ignored, so the pass rate can never be inflated by a checker
that simply does not look at something.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from actions.faults import FaultInjector  # noqa: E402
from engine.dsl import load_workflow  # noqa: E402
from engine.errors import ConcurrentApprovalError  # noqa: E402
from engine.expr import ExpressionError, evaluate_condition, is_else_condition  # noqa: E402
from engine.factory import build_engine  # noqa: E402
from engine.state import RunStatus  # noqa: E402

DEFAULT_CASES = ROOT / "data" / "eval" / "workflow_cases.jsonl"
REPORT_MD = ROOT / "docs" / "evaluation" / "benchmark_report.md"
SUMMARY_JSON = ROOT / "docs" / "evaluation" / "benchmark_summary.json"

HARD_BOUNDARY_BAND = (0.20, 0.25)
# the real model batch must stay inside this band so it is neither a toy nor a
# full offline re-run (the offline assertions depend on the deterministic mock)
REAL_LLM_SAMPLE_BAND = (24, 30)

KNOWN_EXPECT_KEYS = {
    "run_status",
    "node_status",
    "branch",
    "retries_at_least",
    "retries",
    "compensated_order",
    "compensated_set",
    "reverse_commit_order",
    "skipped_non_compensable",
    "interventions_at_least",
    "interventions_persist",
    "schema_repaired",
    "node_repaired",
    "error_type_contains",
    "side_effects",
    "action_result_contains",
    "double_decision_conflict",
    # handled by run_case, not by this function
    "after_approval",
}
# keys that only make sense inside the after_approval phase
PHASE_ONLY_KEYS = {"decision"}

# fault kinds the deterministic mock LLM injects - a real model never reproduces them
LLM_FAULT_KINDS = {"malformed_json", "missing_fields", "invalid_schema", "hallucinated_action"}
# fault kinds that must fail fast without a single retry
NON_RETRYABLE_FAULT_KINDS = {"business_error", "invalid_params", "auth_error"}
NON_RETRYABLE_ERROR_TYPES = {
    "BusinessRuleError",
    "InvalidParameterError",
    "AuthenticationError",
    "ApprovalRejected",
}


def _repo_relative(value: str) -> str:
    """Repo-relative path for the published summary (no local disk layout).

    A path inside the repository is written relative to the repository root and
    anything else is reduced to its file name, so the committed artefacts never
    leak the machine that produced them.
    """
    try:
        return Path(value).resolve().relative_to(ROOT).as_posix()
    except ValueError:
        return Path(value).name


def percentile(values: List[float], pct: float) -> float:
    """Nearest rank percentile (stable for very small samples)."""
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return round(ordered[0], 3)
    rank = max(1, min(len(ordered), int(round(pct / 100.0 * len(ordered) + 0.5))))
    return round(ordered[rank - 1], 3)


def load_cases(path: Path) -> List[Dict[str, Any]]:
    cases: List[Dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                cases.append(json.loads(line))
    return cases


def _node(result: Any, node_id: str) -> Dict[str, Any]:
    for item in result.nodes:
        if item["node_id"] == node_id:
            return item
    return {}


def _retry_counts(result: Any) -> Dict[str, int]:
    counts: Dict[str, int] = {}
    for event in result.timeline:
        if event.get("kind") == "action.retry":
            node_id = event.get("node_id")
            counts[node_id] = counts.get(node_id, 0) + 1
    return counts


def _llm_repaired(result: Any, node_id: str) -> bool:
    llm = (_node(result, node_id).get("output") or {}).get("_llm") or {}
    return bool(llm.get("repaired"))


def _action_repaired(result: Any, node_id: str) -> bool:
    return bool((_node(result, node_id).get("output") or {}).get("repaired"))


def _llm_self_telemetry(result: Any, item: Dict[str, Any]) -> Dict[str, int]:
    """Errors the model produced by itself, with no injected fault at that node.

    A first answer that failed validation and needed a repair round (schema
    loop or the ActionSpec required-params contract), or a node that
    hard-failed on SchemaValidationError, counts as a self-generated error;
    recovery means the node still ended SUCCEEDED. In real-LLM batches this is
    the number the guardrails absorb without any scripted fault - the offline
    mock never triggers it, so the metric stays 0 there by construction.
    """
    injected = {
        fault.get("target")
        for fault in (item.get("faults") or [])
        if fault.get("kind") in LLM_FAULT_KINDS
    }
    calls = errors = recovered = 0
    for node in result.nodes:
        node_id = node["node_id"]
        if node_id in injected:
            continue
        out = node.get("output") or {}
        tel = out.get("_llm") or {}
        if tel:
            calls += 1
            if tel.get("repaired") or int(tel.get("attempts") or 1) > 1 or out.get("repaired"):
                errors += 1
                if node.get("status") == "SUCCEEDED":
                    recovered += 1
        elif node.get("status") == "FAILED" and (node.get("error_type") or "") == (
            "SchemaValidationError"
        ):
            calls += 1
            errors += 1
    return {
        "llm_clean_calls": calls,
        "llm_self_errors": errors,
        "llm_self_recovered": recovered,
    }


def _node_tokens(result: Any, node_id: str) -> int:
    llm = (_node(result, node_id).get("output") or {}).get("_llm") or {}
    try:
        return int(llm.get("tokens") or 0)
    except (TypeError, ValueError):
        return 0


def check_expectations(
    expect: Dict[str, Any],
    result: Any,
    service: Any,
    label: str = "",
    engine: Any = None,
    allowed_extra: Sequence[str] = (),
) -> List[str]:
    """Assert every declared expectation; unknown keys are a failure, not a no-op."""
    failures: List[str] = []
    prefix = f"{label}: " if label else ""

    known = KNOWN_EXPECT_KEYS | set(allowed_extra)
    for key in expect:
        if key not in known:
            failures.append(
                f"{prefix}unsupported assertion key {key!r} - the checker would silently ignore it"
            )

    expected_status = expect.get("run_status")
    if expected_status and result.status.value != expected_status:
        failures.append(f"{prefix}run_status expected {expected_status}, got {result.status.value}")
        # name the node that actually broke the run, so the report explains the
        # failure with evidence instead of guessing from the expectation shape
        for item in result.nodes:
            if item.get("status") != "FAILED":
                continue
            failures.append(
                f"{prefix}node {item['node_id']} failed with {item.get('error_type')}: "
                f"{str(item.get('error') or '')[:240]}"
            )

    statuses = {item["node_id"]: item["status"] for item in result.nodes}
    for node_id, expected in (expect.get("node_status") or {}).items():
        actual = statuses.get(node_id)
        if actual != expected:
            failures.append(f"{prefix}node {node_id} expected {expected}, got {actual}")

    branch = expect.get("branch")
    if branch and statuses.get(branch) != "SUCCEEDED":
        failures.append(f"{prefix}branch {branch} was not executed (got {statuses.get(branch)})")

    retry_counts = _retry_counts(result)
    for node_id, minimum in (expect.get("retries_at_least") or {}).items():
        actual = retry_counts.get(node_id, 0)
        if actual < minimum:
            failures.append(f"{prefix}node {node_id} expected >= {minimum} retries, got {actual}")
    for node_id, maximum in (expect.get("retries") or {}).items():
        actual = retry_counts.get(node_id, 0)
        if actual > maximum:
            failures.append(f"{prefix}node {node_id} expected <= {maximum} retries, got {actual}")

    compensated_nodes = [
        event.get("node_id")
        for event in result.timeline
        if event.get("kind") == "compensation.executed"
    ]
    if "compensated_order" in expect and compensated_nodes != expect["compensated_order"]:
        failures.append(
            f"{prefix}compensation order expected {expect['compensated_order']}, got {compensated_nodes}"
        )
    if "compensated_set" in expect:
        actual_set = sorted(
            item["action_name"]
            for item in result.compensations
            if item["status"] == "COMPENSATED"
        )
        if actual_set != sorted(expect["compensated_set"]):
            failures.append(
                f"{prefix}compensated set expected {sorted(expect['compensated_set'])}, got {actual_set}"
            )
    if expect.get("reverse_commit_order"):
        committed = [
            event.get("node_id")
            for event in result.timeline
            if event.get("kind") == "action.committed"
        ]
        if compensated_nodes != list(reversed(committed)):
            failures.append(
                f"{prefix}compensation order {compensated_nodes} is not the reverse of the "
                f"commit order {committed}"
            )

    skipped = [
        c["action_name"] for c in result.compensations if c["status"] == "SKIPPED_NON_COMPENSABLE"
    ]
    if "skipped_non_compensable" in expect and skipped != expect["skipped_non_compensable"]:
        failures.append(
            f"{prefix}non compensable expected {expect['skipped_non_compensable']}, got {skipped}"
        )
    if "interventions_at_least" in expect:
        actual = len(result.interventions)
        if actual < expect["interventions_at_least"]:
            failures.append(
                f"{prefix}expected >= {expect['interventions_at_least']} interventions, got {actual}"
            )
    if expect.get("interventions_persist"):
        if engine is None:
            failures.append(f"{prefix}interventions_persist needs the engine to re-read the run")
        else:
            fresh = engine.runner.result(result.run_id)
            if not fresh.interventions:
                failures.append(
                    f"{prefix}the manual intervention list did not survive a re-read of the run"
                )

    for node_id, expected in (expect.get("action_result_contains") or {}).items():
        output = _node(result, node_id).get("output") or {}
        # an action node stores {"action", "result", "deduplicated", "ledger_id", ...};
        # the assertion is about the payload the business action returned
        payload = output.get("result") if isinstance(output.get("result"), dict) else output
        for key, value in expected.items():
            if payload.get(key) != value:
                failures.append(
                    f"{prefix}node {node_id} action result[{key!r}] expected {value!r}, "
                    f"got {payload.get(key)!r}"
                )

    for node_id, flag in (expect.get("schema_repaired") or {}).items():
        if _llm_repaired(result, node_id) != bool(flag):
            failures.append(f"{prefix}node {node_id} schema repaired expected {flag}")
    for node_id, flag in (expect.get("node_repaired") or {}).items():
        if _action_repaired(result, node_id) != bool(flag):
            failures.append(f"{prefix}node {node_id} action repaired expected {flag}")
    for node_id, needle in (expect.get("error_type_contains") or {}).items():
        error_type = _node(result, node_id).get("error_type") or ""
        if needle not in error_type:
            failures.append(f"{prefix}node {node_id} error type expected {needle}, got {error_type!r}")
    for action_name, count in (expect.get("side_effects") or {}).items():
        actual = service.side_effect_count(action_name)
        if actual != count:
            failures.append(f"{prefix}side effect {action_name} expected {count}, got {actual}")
    return failures


def _condition_holds(expression: str, ctx: Dict[str, Any]) -> bool:
    """Mirror the engine router: an unresolvable condition simply does not match."""
    try:
        return evaluate_condition(expression, ctx)
    except ExpressionError:
        return False


def _source_branch_taken(source: str, edges: Sequence[Dict[str, Any]], ctx: Dict[str, Any]) -> bool:
    for edge in edges:
        if edge.get("from") != source:
            continue
        when = edge.get("when")
        if not when or is_else_condition(when):
            continue
        if _condition_holds(when, ctx):
            return True
    return False


def _route_enabled(target: str, edges: Sequence[Dict[str, Any]], ctx: Dict[str, Any]) -> bool:
    """The same rule engine/runner.py::_route_enabled applies, on the raw edges."""
    incoming = [edge for edge in edges if edge.get("to") == target]
    if not incoming:
        return True
    for edge in incoming:
        when = edge.get("when")
        if not when:
            return True
        if is_else_condition(when):
            if _source_branch_taken(edge.get("from"), edges, ctx):
                continue
            return True
        if _condition_holds(when, ctx):
            return True
    return False


def derive_routing(item: Dict[str, Any], result: Any) -> Optional[Dict[str, Any]]:
    """Recompute the conditional branches from the verdict the critic really gave.

    The offline `branch` / `node_status` assertions encode the deterministic
    mock verdict, which a real model will not reproduce. What has to hold for
    *every* provider is the routing contract itself: the branches that ran are
    exactly the ones whose declared condition evaluates to true against the
    verdict the critic actually produced. Returns None when the case has no
    conditional edge at all.
    """
    edges = [edge for edge in (item["workflow"].get("edges") or []) if edge.get("when")]
    if not edges:
        return None

    outputs: Dict[str, Any] = {
        node["node_id"]: (node.get("output") or {}) for node in result.nodes
    }
    statuses: Dict[str, str] = {node["node_id"]: node["status"] for node in result.nodes}
    ctx: Dict[str, Any] = {"inputs": item.get("inputs") or {}}
    ctx.update(outputs)
    ctx["nodes"] = outputs
    ctx["vars"] = item["workflow"].get("variables") or {}

    branch_nodes = sorted({edge["to"] for edge in edges})
    sources = sorted({edge["from"] for edge in edges})
    expected = {target for target in branch_nodes if _route_enabled(target, edges, ctx)}
    executed = {target for target in branch_nodes if statuses.get(target) != "SKIPPED"}

    failures: List[str] = []
    verdicts: List[Dict[str, Any]] = []
    for source in sources:
        output = outputs.get(source) or {}
        if "approved" not in output or "score" not in output:
            failures.append(
                f"node {source} did not produce a critic verdict (approved/score), "
                "so the branch cannot be derived from it"
            )
        verdicts.append(
            {
                "case_id": item["case_id"],
                "node_id": source,
                "approved": output.get("approved"),
                "score": output.get("score"),
                "risks": output.get("risks"),
                "expected_branches": sorted(expected),
                "executed_branches": sorted(executed),
            }
        )

    if not executed:
        failures.append(
            "no conditional branch was executed at all - the router must take the "
            f"branch(es) matching the critic verdict {sorted(expected)}"
        )
    if executed != expected:
        failures.append(
            f"branches executed {sorted(executed)} do not match the branches the "
            f"critic verdict enables {sorted(expected)}"
        )
    return {"branch_nodes": branch_nodes, "failures": failures, "verdicts": verdicts}


def _strip_routing(expect: Dict[str, Any], branch_nodes: Sequence[str]) -> Dict[str, Any]:
    """Drop the offline-hardcoded branch assertions of a calibrated case."""
    cleaned = dict(expect)
    cleaned.pop("branch", None)
    node_status = dict(cleaned.get("node_status") or {})
    for target in branch_nodes:
        node_status.pop(target, None)
    if node_status:
        cleaned["node_status"] = node_status
    else:
        cleaned.pop("node_status", None)
    return cleaned


def classify_root_cause(
    item: Dict[str, Any], failures: Sequence[str], *, real_llm: bool = False
) -> str:
    """Explain why a case failed, without inventing anything."""
    reasons: List[str] = []
    fault_kinds = {fault.get("kind") for fault in (item.get("faults") or [])}
    if fault_kinds & LLM_FAULT_KINDS:
        if real_llm:
            reasons.append(
                "LLM 层故障已在 provider 层真实注入，自愈结果取决于真实模型自己的 "
                "repair 能力"
            )
        else:
            reasons.append(
                "LLM 层故障注入（畸形 JSON / 缺字段 / 幻觉动作 / 不可自愈 Schema）只对确定性 "
                "mock provider 生效，真实模型不会复现该故障"
            )
    expect = item.get("expect") or {}
    if expect.get("branch") or expect.get("schema_repaired") or expect.get("node_repaired"):
        if real_llm:
            reasons.append(
                "条件路由已按真实 Critic 判定校准；Schema / 幻觉动作自愈取决于真实模型的 "
                "Worker 与 Critic 输出"
            )
        else:
            reasons.append(
                "条件路由 / Schema 自愈取决于真实模型的 Critic 与 Worker 输出，"
                "与离线确定性断言不一致"
            )
    if expect.get("action_result_contains"):
        reasons.append(
            "下游动作参数取自真实 Worker 输出的 params，真实模型给出的参数结构"
            "与离线确定性 mock 不同，模板取值因此落空"
        )
    if any("LLMProviderError" in str(failure) for failure in failures):
        reasons.append("真实模型调用失败（LLMProviderError），需要检查 Key / 配额 / 网络")
    if real_llm and any("SchemaValidationError" in str(failure) for failure in failures):
        reasons.append(
            "真实模型未能在 Schema 修复预算内给出满足动作参数契约的答案，节点按设计硬失败"
        )
    if not reasons:
        reasons.append("真实模型输出与离线确定性断言不一致（详见失败原因列）")
    return "；".join(reasons)


async def run_case(
    engine: Any, item: Dict[str, Any], *, real_llm: bool = False
) -> Dict[str, Any]:
    started = time.perf_counter()
    injector = FaultInjector.from_config(item.get("faults") or [])
    engine.service.reset()
    workflow = load_workflow(item["workflow"])
    result = await engine.runner.start(workflow, item.get("inputs") or {}, injector=injector)
    phase1_status = result.status.value
    expect = item.get("expect") or {}
    # a real critic decides for itself, so the offline-hardcoded branch is
    # replaced by "the executed branch matches the verdict it really gave"
    routing = derive_routing(item, result) if real_llm else None
    checked = _strip_routing(expect, routing["branch_nodes"]) if routing else expect
    failures = check_expectations(checked, result, engine.service, engine=engine)
    if routing:
        failures.extend(routing["failures"])

    phase = expect.get("after_approval")
    if phase:
        pending = [a for a in result.approvals if a["status"] == "PENDING"]
        if not pending:
            failures.append("after_approval: no pending approval was created")
        else:
            approval_id = pending[0]["approval_id"]
            decision = phase.get("decision", "APPROVED")
            if phase.get("double_decision_conflict"):
                # two operators decide the same gate at once: exactly one may win
                outcomes = await asyncio.gather(
                    *[
                        engine.runner.decide_approval(
                            result.run_id,
                            approval_id,
                            decision,
                            actor=f"race-{index}",
                            comment="concurrent decision",
                        )
                        for index in range(2)
                    ],
                    return_exceptions=True,
                )
                conflicts = [o for o in outcomes if isinstance(o, ConcurrentApprovalError)]
                others = [
                    o
                    for o in outcomes
                    if isinstance(o, BaseException) and not isinstance(o, ConcurrentApprovalError)
                ]
                if len(conflicts) != 1:
                    failures.append(
                        f"after_approval: expected exactly one ConcurrentApprovalError, "
                        f"got {len(conflicts)}"
                    )
                for exc in others:
                    failures.append(f"after_approval: unexpected error {type(exc).__name__}: {exc}")
            else:
                try:
                    await engine.runner.decide_approval(
                        result.run_id,
                        approval_id,
                        decision,
                        actor="benchmark",
                        comment="benchmark decision",
                    )
                except Exception as exc:  # noqa: BLE001
                    failures.append(f"after_approval: decision failed ({type(exc).__name__}: {exc})")
            result = engine.runner.result(result.run_id)
            failures.extend(
                check_expectations(
                    _strip_routing(phase, routing["branch_nodes"]) if routing else phase,
                    result,
                    engine.service,
                    label="after_approval",
                    engine=engine,
                    allowed_extra=PHASE_ONLY_KEYS,
                )
            )

    duration_ms = (time.perf_counter() - started) * 1000.0
    node_durations = [n["duration_ms"] for n in result.nodes if n.get("duration_ms")]
    tokens = sum(_node_tokens(result, node["node_id"]) for node in result.nodes)
    retry_counts = _retry_counts(result)

    schema_expect = expect.get("schema_repaired") or {}
    schema_total = sum(1 for flag in schema_expect.values() if flag)
    schema_ok = sum(
        1 for node_id, flag in schema_expect.items() if flag and _llm_repaired(result, node_id)
    )
    hallucination_expect = expect.get("node_repaired") or {}
    hallucination_total = sum(1 for flag in hallucination_expect.values() if flag)
    hallucination_ok = sum(
        1
        for node_id, flag in hallucination_expect.items()
        if flag and _action_repaired(result, node_id)
    )
    node_ids = {node["id"] for node in item["workflow"]["nodes"]}
    fast_fail_nodes = [
        fault.get("target")
        for fault in (item.get("faults") or [])
        if fault.get("kind") in NON_RETRYABLE_FAULT_KINDS and fault.get("target") in node_ids
    ]
    fast_fail_total = len(fast_fail_nodes)
    fast_fail_ok = sum(
        1
        for node_id in fast_fail_nodes
        if retry_counts.get(node_id, 0) == 0
        and (_node(result, node_id).get("error_type") or "") in NON_RETRYABLE_ERROR_TYPES
    )

    return {
        "case_id": item["case_id"],
        "scenario": item["scenario"],
        "title": item["title"],
        "edge_case": item.get("edge_case", False),
        "hard_boundary": item.get("hard_boundary", False),
        "fault_injection": item.get("fault_injection", False),
        "status": result.status.value,
        "phase1_status": phase1_status,
        "passed": not failures,
        "failures": failures,
        "root_cause": classify_root_cause(item, failures, real_llm=real_llm) if failures else "",
        "critic_verdicts": routing["verdicts"] if routing else [],
        "duration_ms": round(duration_ms, 3),
        "node_durations": node_durations,
        "tokens": tokens,
        "compensations": len(result.compensations),
        "interventions": len(result.interventions),
        "nodes": len(result.nodes),
        "schema_repair_total": schema_total,
        "schema_repair_ok": schema_ok,
        **_llm_self_telemetry(result, item),
        "hallucination_repair_total": hallucination_total,
        "hallucination_repair_ok": hallucination_ok,
        "fast_fail_total": fast_fail_total,
        "fast_fail_ok": fast_fail_ok,
    }


async def run_benchmark(
    cases: List[Dict[str, Any]], provider_kind: str, *, real_llm: bool = False
) -> Tuple[List[Dict[str, Any]], Any]:
    tmp_root = ROOT / ".tmp"
    tmp_root.mkdir(parents=True, exist_ok=True)
    workdir = Path(tempfile.mkdtemp(prefix="flowforge-bench-", dir=str(tmp_root)))
    engine = build_engine(workdir, provider_kind=provider_kind)
    results: List[Dict[str, Any]] = []
    for item in cases:
        results.append(await run_case(engine, item, real_llm=real_llm))
    return results, engine


def aggregate(
    results: List[Dict[str, Any]], cases: List[Dict[str, Any]], provider: str
) -> Dict[str, Any]:
    total = len(results)
    passed = sum(1 for r in results if r["passed"])
    succeeded = sum(1 for r in results if r["status"] == RunStatus.SUCCEEDED.value)

    routing_total = routing_ok = 0
    retry_total = retry_ok = 0
    exhaustion_total = exhaustion_ok = 0
    rollback_total = rollback_ok = 0
    compensation_total = compensation_ok = 0
    approval_total = approval_ok = 0
    dedupe_total = dedupe_ok = 0
    failure_rows: List[Dict[str, Any]] = []
    boundary_rows: List[Dict[str, Any]] = []

    by_case = {item["case_id"]: item for item in cases}
    for row in results:
        item = by_case[row["case_id"]]
        expect = item.get("expect") or {}
        if expect.get("branch"):
            routing_total += 1
            if row["passed"] and row["status"] == RunStatus.SUCCEEDED.value:
                routing_ok += 1
        if expect.get("retries_at_least"):
            if expect.get("run_status") == RunStatus.SUCCEEDED.value:
                retry_total += 1
                if row["status"] == RunStatus.SUCCEEDED.value:
                    retry_ok += 1
            else:
                # the retry budget was expected to run out; the run must end in
                # exactly the declared terminal status (FAILED when nothing was
                # committed yet, ROLLED_BACK once a side effect has to be undone)
                exhaustion_total += 1
                if row["status"] == expect.get("run_status"):
                    exhaustion_ok += 1
        if expect.get("run_status") == RunStatus.ROLLED_BACK.value:
            rollback_total += 1
            if row["status"] == RunStatus.ROLLED_BACK.value:
                rollback_ok += 1
        if expect.get("run_status") == RunStatus.COMPENSATION_FAILED.value:
            compensation_total += 1
            if row["status"] == RunStatus.COMPENSATION_FAILED.value:
                compensation_ok += 1
        if expect.get("run_status") == RunStatus.WAITING_APPROVAL.value:
            approval_total += 1
            if row.get("phase1_status") == RunStatus.WAITING_APPROVAL.value:
                approval_ok += 1
        phase = expect.get("after_approval") or {}
        if phase.get("side_effects"):
            dedupe_total += 1
            if row["passed"]:
                dedupe_ok += 1
        if row["hard_boundary"] or row["fault_injection"]:
            expect_block = item.get("expect") or {}
            boundary_rows.append(
                {
                    "case_id": row["case_id"],
                    "scenario": row["scenario"],
                    "kind": "hard boundary"
                    if row["hard_boundary"]
                    else "fault injection",
                    "expected_run_status": expect_block.get("run_status"),
                    "actual_run_status": row["status"],
                    "phase1_status": row.get("phase1_status"),
                    "expectation_met": row["passed"],
                    "compensations": row["compensations"],
                    "interventions": row["interventions"],
                }
            )
        if not row["passed"]:
            failure_rows.append(
                {
                    "case_id": row["case_id"],
                    "scenario": row["scenario"],
                    "title": row["title"],
                    "hard_boundary": row["hard_boundary"],
                    "fault_injection": row["fault_injection"],
                    "status": row["status"],
                    "failures": row["failures"],
                    "root_cause": row.get("root_cause", ""),
                }
            )

    node_durations: List[float] = []
    for row in results:
        node_durations.extend(row["node_durations"])
    case_durations = [row["duration_ms"] for row in results]

    scenario_stats: Dict[str, Dict[str, Any]] = {}
    for row in results:
        bucket = scenario_stats.setdefault(
            row["scenario"], {"total": 0, "passed": 0, "succeeded": 0, "durations": []}
        )
        bucket["total"] += 1
        bucket["passed"] += 1 if row["passed"] else 0
        bucket["succeeded"] += 1 if row["status"] == RunStatus.SUCCEEDED.value else 0
        bucket["durations"].append(row["duration_ms"])
    for bucket in scenario_stats.values():
        durations = bucket.pop("durations")
        bucket["pass_rate"] = round(bucket["passed"] / bucket["total"], 4)
        bucket["p95_ms"] = percentile(durations, 95)

    edge = sum(1 for item in cases if item.get("edge_case"))
    hard = sum(1 for item in cases if item.get("hard_boundary"))
    fault = sum(1 for item in cases if item.get("fault_injection"))

    schema_total = sum(row["schema_repair_total"] for row in results)
    schema_ok = sum(row["schema_repair_ok"] for row in results)
    hallucination_total = sum(row["hallucination_repair_total"] for row in results)
    hallucination_ok = sum(row["hallucination_repair_ok"] for row in results)
    fast_fail_total = sum(row["fast_fail_total"] for row in results)
    fast_fail_ok = sum(row["fast_fail_ok"] for row in results)

    def ratio(numerator: int, denominator: int) -> float:
        return round(numerator / denominator, 4) if denominator else 0.0

    critic_verdicts: List[Dict[str, Any]] = []
    for row in results:
        critic_verdicts.extend(row.get("critic_verdicts") or [])

    return {
        "provider": provider,
        "total": total,
        "passed": passed,
        "failed": total - passed,
        "end_to_end_pass_rate": ratio(passed, total),
        "system_success_rate": ratio(succeeded, total),
        "routing_accuracy": ratio(routing_ok, routing_total),
        "routing_cases": routing_total,
        "retry_recovery_rate": ratio(retry_ok, retry_total),
        "retry_cases": retry_total,
        "retry_exhaustion_detection_rate": ratio(exhaustion_ok, exhaustion_total),
        "retry_exhaustion_cases": exhaustion_total,
        "rollback_success_rate": ratio(rollback_ok, rollback_total),
        "rollback_cases": rollback_total,
        "compensation_failure_accuracy": ratio(compensation_ok, compensation_total),
        "compensation_failure_cases": compensation_total,
        "approval_interception_rate": ratio(approval_ok, approval_total),
        "approval_cases": approval_total,
        "idempotency_dedupe_rate": ratio(dedupe_ok, dedupe_total),
        "idempotency_cases": dedupe_total,
        "schema_self_heal_rate": ratio(schema_ok, schema_total),
        "schema_self_heal_cases": schema_total,
        "hallucination_repair_rate": ratio(hallucination_ok, hallucination_total),
        "hallucination_repair_cases": hallucination_total,
        "non_retryable_fast_fail_rate": ratio(fast_fail_ok, fast_fail_total),
        "non_retryable_fast_fail_cases": fast_fail_total,
        "total_tokens": sum(row["tokens"] for row in results),
        "llm_health": {
            "clean_calls": sum(row.get("llm_clean_calls", 0) for row in results),
            "self_errors": sum(row.get("llm_self_errors", 0) for row in results),
            "self_recovered": sum(row.get("llm_self_recovered", 0) for row in results),
        },
        "node_duration_ms": {
            "p50": percentile(node_durations, 50),
            "p95": percentile(node_durations, 95),
            "mean": round(statistics.fmean(node_durations), 3) if node_durations else 0.0,
            "samples": len(node_durations),
        },
        "case_duration_ms": {
            "p50": percentile(case_durations, 50),
            "p95": percentile(case_durations, 95),
        },
        "case_taxonomy": {
            "total": len(cases),
            "edge_case": edge,
            "hard_boundary": hard,
            "fault_injection": fault,
            "hard_boundary_ratio": ratio(hard, len(cases)),
            "fault_injection_ratio": ratio(fault, len(cases)),
            "edge_case_ratio": ratio(edge, len(cases)),
            "hard_boundary_band": list(HARD_BOUNDARY_BAND),
        },
        "scenario_stats": scenario_stats,
        "critic_verdicts": critic_verdicts,
        "failures": failure_rows,
        "boundary_cases": boundary_rows,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime()),
    }


def render_report(summary: Dict[str, Any]) -> str:
    tax = summary["case_taxonomy"]
    lines: List[str] = []
    lines.append("# FlowForge 评测报告 / Benchmark Report")
    lines.append("")
    lines.append(f"- 生成时间 / generated: {summary['generated_at']}")
    lines.append(f"- 评测后端 / provider: {summary['provider']}")
    lines.append(f"- 运行模式 / mode: {summary.get('mode', 'offline')}")
    lines.append(f"- 用例总数 / cases: **{summary['total']}**")
    lines.append(
        f"- 端到端通过率 / end-to-end pass rate: **{summary['end_to_end_pass_rate'] * 100:.2f}%** "
        f"({summary['passed']}/{summary['total']})"
    )
    lines.append(
        f"- 工作流真实成功率 / workflow success rate: **{summary['system_success_rate'] * 100:.2f}%** "
        "（其余用例按设计必须失败、回滚或被审批拦截，因此不存在虚假的 100%）"
    )
    if summary.get("sampling"):
        lines.append(f"- 抽样方式 / sampling: {summary['sampling']}")
    lines.append("")
    lines.append("## 1. 核心指标")
    lines.append("")
    lines.append("| 指标 | 数值 | 样本 |")
    lines.append("| --- | --- | --- |")
    lines.append(
        f"| 条件路由准确率 | {summary['routing_accuracy'] * 100:.2f}% | {summary['routing_cases']} |"
    )
    lines.append(
        f"| 重试恢复率 | {summary['retry_recovery_rate'] * 100:.2f}% | {summary['retry_cases']} |"
    )
    lines.append(
        f"| 重试耗尽识别率 | {summary['retry_exhaustion_detection_rate'] * 100:.2f}% | "
        f"{summary['retry_exhaustion_cases']} |"
    )
    lines.append(
        f"| 不可重试错误快失败准确率 | {summary['non_retryable_fast_fail_rate'] * 100:.2f}% | "
        f"{summary['non_retryable_fast_fail_cases']} |"
    )
    lines.append(
        f"| Schema 自愈成功率 | {summary['schema_self_heal_rate'] * 100:.2f}% | "
        f"{summary['schema_self_heal_cases']} |"
    )
    lines.append(
        f"| 幻觉动作修复率 | {summary['hallucination_repair_rate'] * 100:.2f}% | "
        f"{summary['hallucination_repair_cases']} |"
    )
    lines.append(
        f"| 回滚成功率 | {summary['rollback_success_rate'] * 100:.2f}% | {summary['rollback_cases']} |"
    )
    lines.append(
        f"| 补偿失败判定准确率 | {summary['compensation_failure_accuracy'] * 100:.2f}% | "
        f"{summary['compensation_failure_cases']} |"
    )
    lines.append(
        f"| 审批拦截率 | {summary['approval_interception_rate'] * 100:.2f}% | {summary['approval_cases']} |"
    )
    lines.append(
        f"| 幂等去重率 | {summary['idempotency_dedupe_rate'] * 100:.2f}% | {summary['idempotency_cases']} |"
    )
    lines.append(
        f"| 节点耗时 P50 / P95 | {summary['node_duration_ms']['p50']} ms / "
        f"{summary['node_duration_ms']['p95']} ms | {summary['node_duration_ms']['samples']} 个节点 |"
    )
    lines.append(
        f"| 单用例耗时 P50 / P95 | {summary['case_duration_ms']['p50']} ms / "
        f"{summary['case_duration_ms']['p95']} ms | {summary['total']} |"
    )
    lines.append(f"| LLM 总 Token | {summary['total_tokens']} | {summary['total']} |")
    lines.append("")
    lines.append("## 2. 用例构成与硬边界占比")
    lines.append("")
    lines.append("| 口径 | 数量 | 占比 |")
    lines.append("| --- | --- | --- |")
    lines.append(
        f"| 硬边界用例（引擎必须不能报成功） | {tax['hard_boundary']} | "
        f"{tax['hard_boundary_ratio'] * 100:.2f}% |"
    )
    lines.append(
        f"| 故障注入用例 | {tax['fault_injection']} | {tax['fault_injection_ratio'] * 100:.2f}% |"
    )
    lines.append(
        f"| 两者并集 | {tax['edge_case']} | {tax['edge_case_ratio'] * 100:.2f}% |"
    )
    lines.append("")
    lines.append(
        f"硬边界占比目标区间为 {HARD_BOUNDARY_BAND[0] * 100:.0f}%-{HARD_BOUNDARY_BAND[1] * 100:.0f}%，"
        f"当前 {tax['hard_boundary_ratio'] * 100:.2f}%。"
    )
    lines.append("")
    lines.append("## 3. 分场景结果")
    lines.append("")
    lines.append("| 场景 | 用例数 | 通过 | 通过率 | 运行成功数 | P95 耗时 |")
    lines.append("| --- | --- | --- | --- | --- | --- |")
    for name, stats in sorted(summary["scenario_stats"].items()):
        lines.append(
            f"| {name} | {stats['total']} | {stats['passed']} | {stats['pass_rate'] * 100:.2f}% | "
            f"{stats['succeeded']} | {stats['p95_ms']} ms |"
        )
    lines.append("")
    lines.append("## 4. 失败与边界案例拆解")
    lines.append("")
    if not summary["failures"]:
        lines.append("本次运行没有失败用例。")
    else:
        lines.append("| 用例 | 场景 | 期望边界 | 实际状态 | 失败原因 | 根因分析 |")
        lines.append("| --- | --- | --- | --- | --- | --- |")
        for row in summary["failures"]:
            reason = "; ".join(row["failures"]).replace("|", "/")
            root_cause = (row.get("root_cause") or "-").replace("|", "/")
            lines.append(
                f"| {row['case_id']} | {row['scenario']} | "
                f"{'hard boundary' if row['hard_boundary'] else ('fault injection' if row['fault_injection'] else '-')} | "
                f"{row['status']} | {reason} | {root_cause} |"
            )
    lines.append("")
    lines.append("### 4.1 硬边界用例（引擎必须不能报成功）")
    lines.append("")
    hard_rows = [row for row in summary.get("boundary_cases", []) if row["kind"] == "hard boundary"]
    if not hard_rows:
        lines.append("本次运行没有硬边界用例。")
    else:
        lines.append("（审批类用例的『期望终态』是审批前的状态，『实际终态』是裁决后的最终状态）")
        lines.append("")
        lines.append("| 用例 | 场景 | 期望终态 | 实际终态 | 裁决前状态 | 判定 | 补偿笔数 | 人工介入 |")
        lines.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
        for row in hard_rows:
            lines.append(
                f"| {row['case_id']} | {row['scenario']} | {row['expected_run_status']} | "
                f"{row['actual_run_status']} | {row.get('phase1_status') or '-'} | "
                f"{'符合预期' if row['expectation_met'] else '不符合预期'} | "
                f"{row['compensations']} | {row['interventions']} |"
            )
    lines.append("")
    lines.append("### 4.2 故障注入用例")
    lines.append("")
    fault_rows = [row for row in summary.get("boundary_cases", []) if row["kind"] == "fault injection"]
    if not fault_rows:
        lines.append("本次运行没有故障注入用例。")
    else:
        lines.append("| 用例 | 场景 | 期望终态 | 实际终态 | 判定 |")
        lines.append("| --- | --- | --- | --- | --- |")
        for row in fault_rows:
            lines.append(
                f"| {row['case_id']} | {row['scenario']} | {row['expected_run_status']} | "
                f"{row['actual_run_status']} | {'符合预期' if row['expectation_met'] else '不符合预期'} |"
            )
    verdicts = summary.get("critic_verdicts") or []
    if verdicts:
        lines.append("")
        lines.append("### 4.3 真实 Critic 判定记录（路由断言按实际判定校准）")
        lines.append("")
        lines.append(
            "真实模型不会背出离线 mock 写死的分支，因此 real-llm 模式下路由断言校验的是"
            "『实际执行的分支与真实 Critic 产出的 approved / score 严格一致』。"
        )
        lines.append("")
        lines.append("| 用例 | Critic 节点 | approved | score | 判定应走分支 | 实际执行分支 |")
        lines.append("| --- | --- | --- | --- | --- | --- |")
        for row in verdicts:
            lines.append(
                f"| {row['case_id']} | {row['node_id']} | {row['approved']} | {row['score']} | "
                f"{', '.join(row['expected_branches']) or '-'} | "
                f"{', '.join(row['executed_branches']) or '-'} |"
            )
    multi = summary.get("multi_round")
    if multi:
        lines.append("")
        lines.append(f"## 4.5 多轮稳定性（{multi['rounds']} 轮重复批次）")
        lines.append("")
        lines.append(
            f"- 逐轮端到端通过率：" + ", ".join(f"{r * 100:.2f}%" for r in multi["round_pass_rates"])
            + f"；均值 ± σ = **{multi['pass_rate_mean'] * 100:.2f}% ± "
            f"{multi['pass_rate_stdev'] * 100:.2f} pp**；最低单轮 {multi['min_round_pass_rate'] * 100:.2f}%"
        )
        lines.append(
            f"- 用例稳定性（k-of-{multi['rounds']}）：**{multi['cases_stable_pass']} 例全轮通过 / "
            f"{multi['cases_flaky']} 例不稳定 / {multi['cases_always_fail']} 例全轮失败**"
        )
        if multi["flaky_case_ids"]:
            lines.append(f"- 不稳定用例：{', '.join(multi['flaky_case_ids'])}")
        health = multi["llm_health_pooled"]
        if multi["self_error_rate"] is not None:
            lines.append(
                f"- LLM **自发错误率**（未注入故障的节点上首轮输出即不合契约，含修复预算耗尽的硬失败）："
                f"**{multi['self_error_rate'] * 100:.2f}%**（{health['self_errors']}/{health['clean_calls']}）"
            )
            if multi["self_repair_recovery_rate"] is not None:
                lines.append(
                    f"- 自发错误**修复恢复率**（回灌错误后该节点仍跑通）："
                    f"**{multi['self_repair_recovery_rate'] * 100:.2f}%**"
                    f"（{health['self_recovered']}/{health['self_errors']}）"
                )
        cost = multi.get("cost_usd_estimate")
        lines.append(
            f"- 全部轮次 Token 合计：{multi['total_tokens_all_rounds']}"
            + (
                f"；按 ${multi['price_usd_per_1m_tokens']}/1M tokens 混合计价估算 ≈ **${cost}**"
                if cost
                else "（未设置 --price-per-1m-tokens，不估算成本）"
            )
        )
        lines.append(
            "- 口径：主报告表格与失败明细属于**最后一轮**；逐轮差异只在这里以 k-of-N 稳定性呈现，"
            "自发错误统计跨全部轮次合并（注入故障的节点已剔除，不与脚本化故障混算）。"
        )

    lines.append("")
    lines.append("## 5. 指标口径说明")
    lines.append("")
    lines.append(
        "- **端到端通过率**：每条用例的断言（运行状态、节点状态、补偿顺序、幂等副作用计数等）"
        "全部满足才算通过。评测脚本遇到未实现的断言键会直接判失败，不会静默跳过。"
    )
    lines.append(
        "- **工作流真实成功率**：运行最终状态为 SUCCEEDED 的比例。其余用例按设计必须失败 / 回滚 / "
        "被审批拦截，所以该值天然小于 100%，用于避免自欺欺人的满分。"
    )
    lines.append(
        "- **硬边界用例**：引擎必须**不能**报成功的一类用例（不可恢复错误、不可逆动作、补偿失败、"
        "审批驳回、不可自愈的 Schema 违例）。占比控制在 20%-25%，确保评测集不是清一色的 happy path。"
    )
    lines.append(
        "- **故障注入用例**：通过确定性故障注入器制造网络/限流/服务端错误、补偿失败、畸形 JSON、"
        "幻觉动作名等故障的用例。"
    )
    lines.append(
        "- **不可重试错误快失败准确率**：注入了不可重试故障（业务违例 / 参数非法 / 鉴权失败）的节点，"
        "必须一次都不重试并以不可重试错误类型失败的比例。"
    )
    lines.append(
        "- **Schema 自愈成功率 / 幻觉动作修复率**：注入了畸形 JSON、缺字段或幻觉动作名的节点，"
        "最终被修复并成功的比例。"
    )
    if summary.get("critic_verdicts"):
        lines.append(
            "- **real-llm 条件路由准确率**：分支不再与离线 mock 的写死分支比对，而是校验"
            "『实际执行的分支集合 == 真实 Critic 判定使能的条件分支集合』；无任何分支被执行"
            "直接判失败。"
        )
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("由 eval/run_benchmark.py 自动生成。")
    lines.append("")
    return "\n".join(lines)


def stratified_sample(cases: List[Dict[str, Any]], per_scenario: int) -> List[Dict[str, Any]]:
    """Deterministic stratified sample: the same cases for the same input file.

    Each scenario contributes `per_scenario` cases picked at an even stride
    over the case id order, so the sample spans the whole scenario instead of
    only its first (usually happy path) cases.
    """
    buckets: Dict[str, List[Dict[str, Any]]] = {}
    for item in cases:
        buckets.setdefault(item["scenario"], []).append(item)
    picked: List[Dict[str, Any]] = []
    for name in sorted(buckets):
        bucket = sorted(buckets[name], key=lambda case: case["case_id"])
        if len(bucket) <= per_scenario:
            picked.extend(bucket)
            continue
        step = len(bucket) / per_scenario
        for index in range(per_scenario):
            picked.append(bucket[int(index * step)])
    return picked


def multi_round_stats(
    rounds: List[Dict[str, Any]],
    case_rows: List[List[Dict[str, Any]]],
    price_per_1m: float,
) -> Dict[str, Any]:
    """k-of-N stability across repeated real-model batches, pooled self-error
    telemetry and a blended cost estimate. Detailed failure lists belong to
    the LAST round only (that summary is the report body); earlier rounds are
    folded into per-case pass tallies, so flakiness stays visible without
    pretending the rounds are byte-identical.
    """
    repeats = len(rounds)
    rates = [row["end_to_end_pass_rate"] for row in rounds]
    tally: Dict[str, int] = {}
    for rows in case_rows:
        for row in rows:
            tally[row["case_id"]] = tally.get(row["case_id"], 0) + int(row["passed"])
    stable = [c for c, k in tally.items() if k == repeats]
    never = [c for c, k in tally.items() if k == 0]
    flaky = sorted(set(tally) - set(stable) - set(never))
    health = {
        key: sum(row["llm_health"][key] for row in rounds)
        for key in ("clean_calls", "self_errors", "self_recovered")
    }
    tokens_all = sum(row["total_tokens"] for row in rounds)
    return {
        "rounds": repeats,
        "round_pass_rates": [round(r, 4) for r in rates],
        "pass_rate_mean": round(statistics.fmean(rates), 4),
        "pass_rate_stdev": round(statistics.pstdev(rates), 4),
        "min_round_pass_rate": round(min(rates), 4),
        "cases_stable_pass": len(stable),
        "cases_flaky": len(flaky),
        "cases_always_fail": len(never),
        "flaky_case_ids": flaky,
        "llm_health_pooled": health,
        "self_error_rate": (
            round(health["self_errors"] / health["clean_calls"], 4)
            if health["clean_calls"]
            else None
        ),
        "self_repair_recovery_rate": (
            round(health["self_recovered"] / health["self_errors"], 4)
            if health["self_errors"]
            else None
        ),
        "total_tokens_all_rounds": tokens_all,
        "price_usd_per_1m_tokens": price_per_1m,
        "cost_usd_estimate": (
            round(tokens_all / 1_000_000 * price_per_1m, 4) if price_per_1m else None
        ),
    }


async def amain(args: argparse.Namespace) -> int:
    cases = load_cases(Path(args.cases))
    if args.scenario:
        cases = [c for c in cases if c["scenario"] in args.scenario.split(",")]
    sampling = ""
    if args.real_llm:
        cases = stratified_sample(cases, args.real_llm_per_scenario)
        sampling = (
            f"跨 {len({c['scenario'] for c in cases})} 个场景分层确定性抽样，"
            f"每场景 {args.real_llm_per_scenario} 条，共 {len(cases)} 条"
        )
        if not (REAL_LLM_SAMPLE_BAND[0] <= len(cases) <= REAL_LLM_SAMPLE_BAND[1]):
            print(
                f"[benchmark] FAILED: real LLM sample size {len(cases)} is outside "
                f"{REAL_LLM_SAMPLE_BAND}",
                file=sys.stderr,
            )
            return 2
    elif args.limit:
        cases = cases[: args.limit]

    provider_kind = "real" if args.real_llm else "mock"
    min_pass_rate = args.real_llm_min_pass_rate if args.real_llm else args.min_pass_rate
    enforce_band = not args.real_llm
    print(
        f"[benchmark] running {len(cases)} cases with provider={provider_kind}",
        file=sys.stderr if args.json else sys.stdout,
    )
    started = time.perf_counter()
    repeats = max(1, args.real_llm_repeats) if args.real_llm else 1
    rounds: List[Dict[str, Any]] = []
    case_rows: List[List[Dict[str, Any]]] = []
    provider_name = provider_kind
    for round_index in range(repeats):
        if repeats > 1:
            print(
                f"[benchmark] round {round_index + 1}/{repeats}",
                file=sys.stderr if args.json else sys.stdout,
            )
        results, engine = await run_benchmark(cases, provider_kind, real_llm=args.real_llm)
        provider_name = getattr(engine.provider, "name", provider_kind)
        rounds.append(aggregate(results, cases, provider_name))
        case_rows.append(
            [{"case_id": row["case_id"], "passed": bool(row["passed"])} for row in results]
        )
    elapsed = time.perf_counter() - started

    summary = rounds[-1]
    summary["mode"] = "real-llm-stratified" if args.real_llm else "offline"
    summary["wall_clock_s"] = round(elapsed, 3)
    summary["case_file"] = _repo_relative(args.cases)
    summary["sampling"] = sampling
    if repeats > 1:
        summary["mode"] = f"real-llm-stratified-{repeats}x"
        summary["multi_round"] = multi_round_stats(rounds, case_rows, args.price_per_1m_tokens)

    report_path = Path(args.report)
    summary_path = Path(args.summary)
    if args.real_llm and report_path == REPORT_MD and summary_path == SUMMARY_JSON:
        # the real-model batch must not clobber the offline report artefacts
        suffix = "_multi" if repeats > 1 else ""
        report_path = REPORT_MD.with_name(f"benchmark_report_real_llm{suffix}.md")
        summary_path = SUMMARY_JSON.with_name(f"benchmark_summary_real_llm{suffix}.json")
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(render_report(summary), encoding="utf-8")
    summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

    if args.json:
        # machine readable: the full summary (failures included) on stdout,
        # the informational lines on stderr so `--json | jq` stays parseable
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        info = sys.stderr
    else:
        printable = {k: v for k, v in summary.items() if k != "failures"}
        print(json.dumps(printable, ensure_ascii=False, indent=2))
        if summary["failures"]:
            print("[benchmark] failing cases:")
            for row in summary["failures"]:
                print(f"  - {row['case_id']} {row['status']}: {'; '.join(row['failures'])}")
        info = sys.stdout
    print(f"[benchmark] report  -> {report_path}", file=info)
    print(f"[benchmark] summary -> {summary_path}", file=info)

    band = summary["case_taxonomy"]["hard_boundary_ratio"]
    problems = []
    if summary["end_to_end_pass_rate"] < min_pass_rate:
        problems.append(
            f"pass rate {summary['end_to_end_pass_rate']:.4f} < required {min_pass_rate}"
        )
    if enforce_band and not (HARD_BOUNDARY_BAND[0] <= band <= HARD_BOUNDARY_BAND[1]):
        problems.append(f"hard boundary ratio {band:.4f} outside {HARD_BOUNDARY_BAND}")
    if args.real_llm:
        multi = summary.get("multi_round")
        tokens_all = multi["total_tokens_all_rounds"] if multi else summary["total_tokens"]
        # a real-model batch that produced no token at all means the provider
        # integration is broken, whatever the pass rate happens to be
        if tokens_all <= 0:
            problems.append("the real provider produced no tokens - the integration is broken")
        provider_errors = [
            row["case_id"]
            for row in summary["failures"]
            if any("LLMProviderError" in str(item) for item in row["failures"])
        ]
        if provider_errors:
            problems.append(f"real provider errors in {len(provider_errors)} case(s): {provider_errors}")
        if multi and multi["min_round_pass_rate"] < min_pass_rate:
            problems.append(
                f"a repeat round fell below the floor: round pass rates "
                f"{multi['round_pass_rates']} < {min_pass_rate}"
            )
    if problems:
        print("[benchmark] FAILED: " + "; ".join(problems), file=info)
        return 2
    print("[benchmark] OK", file=info)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="run the FlowForge benchmark")
    parser.add_argument("--cases", default=str(DEFAULT_CASES))
    parser.add_argument("--report", default=str(REPORT_MD), help="markdown report path")
    parser.add_argument("--summary", default=str(SUMMARY_JSON), help="json summary path")
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--scenario", default="")
    parser.add_argument("--real-llm", action="store_true", help="use the real LLM provider")
    parser.add_argument(
        "--real-llm-per-scenario",
        type=int,
        default=5,
        help="cases picked per scenario by the deterministic stratified sampler",
    )
    parser.add_argument(
        "--real-llm-min-pass-rate",
        type=float,
        default=0.3,
        help="pass rate floor for the real model batch. It is deliberately low: the "
        "offline assertions rely on the deterministic mock critic and on LLM level "
        "fault injection, neither of which a real model reproduces. The batch also "
        "fails when the provider produced no tokens or raised LLMProviderError.",
    )
    parser.add_argument("--min-pass-rate", type=float, default=0.95)
    parser.add_argument(
        "--real-llm-repeats",
        type=int,
        default=1,
        help="run the stratified real-model batch N times to measure per-case "
        "k-of-N stability and pooled self-generated error/recovery rates; "
        "requires --real-llm",
    )
    parser.add_argument(
        "--price-per-1m-tokens",
        type=float,
        default=0.0,
        help="blended USD price per 1M tokens for the cost estimate (0 = no estimate)",
    )
    parser.add_argument("--json", action="store_true", help="print the summary as JSON only")
    args = parser.parse_args()
    return asyncio.run(amain(args))


if __name__ == "__main__":
    raise SystemExit(main())
