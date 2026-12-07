"""Run the FlowForge workflow / guardrail benchmark.

    python -m eval.run_benchmark                     # offline (deterministic mock LLM)
    python -m eval.run_benchmark --real-llm          # small real-model smoke batch
    python -m eval.run_benchmark --limit 20 --json   # subset, machine readable output

The report is written to docs/evaluation/benchmark_report.md and the machine
readable summary to docs/evaluation/benchmark_summary.json.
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
from typing import Any, Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from actions.faults import FaultInjector  # noqa: E402
from engine.dsl import load_workflow  # noqa: E402
from engine.factory import build_engine  # noqa: E402
from engine.state import RunStatus  # noqa: E402

DEFAULT_CASES = ROOT / "data" / "eval" / "workflow_cases.jsonl"
REPORT_MD = ROOT / "docs" / "evaluation" / "benchmark_report.md"
SUMMARY_JSON = ROOT / "docs" / "evaluation" / "benchmark_summary.json"

HARD_BOUNDARY_BAND = (0.20, 0.25)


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


def check_expectations(
    expect: Dict[str, Any], result: Any, service: Any, label: str = ""
) -> List[str]:
    failures: List[str] = []
    prefix = f"{label}: " if label else ""

    expected_status = expect.get("run_status")
    if expected_status and result.status.value != expected_status:
        failures.append(f"{prefix}run_status expected {expected_status}, got {result.status.value}")

    statuses = {item["node_id"]: item["status"] for item in result.nodes}
    for node_id, expected in (expect.get("node_status") or {}).items():
        actual = statuses.get(node_id)
        if actual != expected:
            failures.append(f"{prefix}node {node_id} expected {expected}, got {actual}")

    branch = expect.get("branch")
    if branch and statuses.get(branch) != "SUCCEEDED":
        failures.append(f"{prefix}branch {branch} was not executed (got {statuses.get(branch)})")

    retry_counts: Dict[str, int] = {}
    for event in result.timeline:
        if event.get("kind") == "action.retry":
            retry_counts[event.get("node_id")] = retry_counts.get(event.get("node_id"), 0) + 1
    for node_id, minimum in (expect.get("retries_at_least") or {}).items():
        actual = retry_counts.get(node_id, 0)
        if actual < minimum:
            failures.append(f"{prefix}node {node_id} expected >= {minimum} retries, got {actual}")
    for node_id, maximum in (expect.get("retries") or {}).items():
        actual = retry_counts.get(node_id, 0)
        if actual > maximum:
            failures.append(f"{prefix}node {node_id} expected <= {maximum} retries, got {actual}")

    compensated = [
        event.get("message")
        for event in result.timeline
        if event.get("kind") == "compensation.executed"
    ]
    if "compensated_order" in expect and compensated != expect["compensated_order"]:
        failures.append(
            f"{prefix}compensation order expected {expect['compensated_order']}, got {compensated}"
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
    for node_id, flag in (expect.get("schema_repaired") or {}).items():
        llm = (_node(result, node_id).get("output") or {}).get("_llm") or {}
        if bool(llm.get("repaired")) != bool(flag):
            failures.append(f"{prefix}node {node_id} schema repaired expected {flag}")
    for node_id, flag in (expect.get("node_repaired") or {}).items():
        repaired = bool((_node(result, node_id).get("output") or {}).get("repaired"))
        if repaired != bool(flag):
            failures.append(f"{prefix}node {node_id} action repaired expected {flag}")
    for node_id, needle in (expect.get("error_type_contains") or {}).items():
        error_type = _node(result, node_id).get("error_type") or ""
        if needle not in error_type:
            failures.append(f"{prefix}node {node_id} error type expected {needle}, got {error_type!r}")
    for action_name, count in (expect.get("side_effects") or {}).items():
        actual = service.side_effect_count(action_name)
        if actual != count:
            failures.append(
                f"{prefix}side effect {action_name} expected {count}, got {actual}"
            )
    return failures


async def run_case(engine: Any, item: Dict[str, Any]) -> Dict[str, Any]:
    started = time.perf_counter()
    injector = FaultInjector.from_config(item.get("faults") or [])
    engine.service.reset()
    workflow = load_workflow(item["workflow"])
    result = await engine.runner.start(
        workflow, item.get("inputs") or {}, injector=injector
    )
    phase1_status = result.status.value
    failures = check_expectations(item.get("expect") or {}, result, engine.service)

    phase = (item.get("expect") or {}).get("after_approval")
    if phase:
        pending = [a for a in result.approvals if a["status"] == "PENDING"]
        if not pending:
            failures.append("after_approval: no pending approval was created")
        else:
            try:
                await engine.runner.decide_approval(
                    result.run_id,
                    pending[0]["approval_id"],
                    phase.get("decision", "APPROVED"),
                    actor="benchmark",
                    comment="benchmark decision",
                )
            except Exception as exc:  # noqa: BLE001
                failures.append(f"after_approval: decision failed ({type(exc).__name__}: {exc})")
            result = engine.runner.result(result.run_id)
            failures.extend(
                check_expectations(phase, result, engine.service, label="after_approval")
            )

    duration_ms = (time.perf_counter() - started) * 1000.0
    node_durations = [n["duration_ms"] for n in result.nodes if n.get("duration_ms")]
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
        "duration_ms": round(duration_ms, 3),
        "node_durations": node_durations,
        "compensations": len(result.compensations),
        "interventions": len(result.interventions),
        "nodes": len(result.nodes),
    }


async def run_benchmark(
    cases: List[Dict[str, Any]], provider_kind: str
) -> Tuple[List[Dict[str, Any]], Any]:
    workdir = Path(tempfile.mkdtemp(prefix="flowforge-bench-", dir=str(ROOT / ".tmp")))
    engine = build_engine(workdir, provider_kind=provider_kind)
    results: List[Dict[str, Any]] = []
    for item in cases:
        results.append(await run_case(engine, item))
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
            elif expect.get("run_status") == RunStatus.FAILED.value:
                exhaustion_total += 1
                if row["status"] == RunStatus.FAILED.value:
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

    def ratio(numerator: int, denominator: int) -> float:
        return round(numerator / denominator, 4) if denominator else 0.0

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
        lines.append("| 用例 | 场景 | 期望边界 | 实际状态 | 失败原因 |")
        lines.append("| --- | --- | --- | --- | --- |")
        for row in summary["failures"]:
            reason = "; ".join(row["failures"]).replace("|", "/")
            lines.append(
                f"| {row['case_id']} | {row['scenario']} | "
                f"{'hard boundary' if row['hard_boundary'] else ('fault injection' if row['fault_injection'] else '-')} | "
                f"{row['status']} | {reason} |"
            )
    lines.append("")
    lines.append("### 4.1 硬边界用例（引擎必须不能报成功）")
    lines.append("")
    hard_rows = [row for row in summary.get("boundary_cases", []) if row["kind"] == "hard boundary"]
    if not hard_rows:
        lines.append("本次运行没有硬边界用例。")
    else:
        lines.append(
            "（审批类用例的『期望终态』是审批前的状态，『实际终态』是裁决后的最终状态）"
        )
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
    lines.append("")
    lines.append("## 5. 指标口径说明")
    lines.append("")
    lines.append(
        "- **端到端通过率**：每条用例的断言（运行状态、节点状态、补偿顺序、幂等副作用计数等）"
        "全部满足才算通过。"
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
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("由 eval/run_benchmark.py 自动生成。")
    lines.append("")
    return "\n".join(lines)


async def amain(args: argparse.Namespace) -> int:
    cases = load_cases(Path(args.cases))
    if args.scenario:
        cases = [c for c in cases if c["scenario"] in args.scenario.split(",")]
    if args.real_llm:
        allowed = [item.strip() for item in args.real_llm_scenarios.split(",") if item.strip()]
        smoke = [case for case in cases if case["scenario"] in allowed]
        cases = smoke[: args.real_llm_limit]
    elif args.limit:
        cases = cases[: args.limit]

    provider_kind = "real" if args.real_llm else "mock"
    min_pass_rate = args.real_llm_min_pass_rate if args.real_llm else args.min_pass_rate
    enforce_band = not args.real_llm
    print(f"[benchmark] running {len(cases)} cases with provider={provider_kind}")
    started = time.perf_counter()
    results, engine = await run_benchmark(cases, provider_kind)
    elapsed = time.perf_counter() - started

    provider_name = getattr(engine.provider, "name", provider_kind)
    summary = aggregate(results, cases, provider_name)
    summary["mode"] = "real-llm-smoke" if args.real_llm else "offline"
    summary["wall_clock_s"] = round(elapsed, 3)
    summary["case_file"] = args.cases

    report_path = Path(args.report)
    summary_path = Path(args.summary)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(render_report(summary), encoding="utf-8")
    summary_path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    printable = {k: v for k, v in summary.items() if k != "failures"}
    print(json.dumps(printable, ensure_ascii=False, indent=2))
    if summary["failures"]:
        print("[benchmark] failing cases:")
        for row in summary["failures"]:
            print(f"  - {row['case_id']} {row['status']}: {'; '.join(row['failures'])}")
    print(f"[benchmark] report  -> {report_path}")
    print(f"[benchmark] summary -> {summary_path}")

    band = summary["case_taxonomy"]["hard_boundary_ratio"]
    problems = []
    if summary["end_to_end_pass_rate"] < min_pass_rate:
        problems.append(
            f"pass rate {summary['end_to_end_pass_rate']:.4f} < required {min_pass_rate}"
        )
    if enforce_band and not (HARD_BOUNDARY_BAND[0] <= band <= HARD_BOUNDARY_BAND[1]):
        problems.append(f"hard boundary ratio {band:.4f} outside {HARD_BOUNDARY_BAND}")
    if problems:
        print("[benchmark] FAILED: " + "; ".join(problems))
        return 2
    print("[benchmark] OK")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="run the FlowForge benchmark")
    parser.add_argument("--cases", default=str(DEFAULT_CASES))
    parser.add_argument("--report", default=str(REPORT_MD), help="markdown report path")
    parser.add_argument("--summary", default=str(SUMMARY_JSON), help="json summary path")
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--scenario", default="")
    parser.add_argument("--real-llm", action="store_true", help="use the real LLM provider")
    parser.add_argument("--real-llm-limit", type=int, default=6)
    parser.add_argument(
        "--real-llm-scenarios",
        default="transient_fault,saga_compensation,approval_idempotency",
        help="scenarios used by the real model smoke batch (their expectations do not "
        "depend on the deterministic mock critic)",
    )
    parser.add_argument(
        "--real-llm-min-pass-rate",
        type=float,
        default=0.0,
        help="pass rate gate for the real model smoke batch (the real model is not the "
        "deterministic mock, so the full offline assertions do not apply)",
    )
    parser.add_argument("--min-pass-rate", type=float, default=0.95)
    parser.add_argument("--json", action="store_true", help="print the summary as JSON only")
    args = parser.parse_args()
    return asyncio.run(amain(args))


if __name__ == "__main__":
    raise SystemExit(main())
