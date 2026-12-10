"""Negative control: prove the evaluation detects missing guardrails.

An eval suite that always passes measures nothing. This script removes one
guardrail at a time (in memory, never in the shipped code paths), reruns the
full 121-case offline suite, and asserts the cases that DEPEND on that
guardrail now fail:

    saga        compensate() replaced by a no-op success  -> every case that
                expects ROLLED_BACK / COMPENSATION_FAILED must fail
    approval    _approval_required() pinned to False      -> every case that
                parks in WAITING_APPROVAL or decides a gate must fail
    idempotency ledger bypassed, every action really runs -> side-effect
                counting cases must detect the duplicate effects

Plus a control run (no ablation) that must stay 121/121 - a harness that
cannot pass when healthy is as useless as one that cannot fail when broken.

    python -m eval.ablation            # full matrix, writes the report
    python -m eval.ablation --only saga

Exit code 2 means an ablation axis failed to expose its dependent cases.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from guards.idempotency import IdempotencyOutcome  # noqa: E402
from eval.run_benchmark import run_case  # noqa: E402

CASES_FILE = ROOT / "data" / "eval" / "workflow_cases.jsonl"


def _git_rev() -> str:
    """Commit SHA at generation time, to bind published numbers to a code version."""
    try:
        proc = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=5,
        )
        return proc.stdout.strip() if proc.returncode == 0 else ""
    except Exception:
        return ""
REPORT_PATH = ROOT / "docs" / "evaluation" / "ablation_report.md"
SUMMARY_PATH = ROOT / "docs" / "evaluation" / "ablation_summary.json"

AXES = ("saga", "approval", "idempotency")


def load_cases() -> List[Dict[str, Any]]:
    with CASES_FILE.open(encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


def targeted_ids(axis: str, cases: List[Dict[str, Any]]) -> List[str]:
    out = []
    for item in cases:
        expect = item.get("expect") or {}
        if axis == "saga":
            if expect.get("run_status") in ("ROLLED_BACK", "COMPENSATION_FAILED"):
                out.append(item["case_id"])
        elif axis == "approval":
            if expect.get("run_status") == "WAITING_APPROVAL" or expect.get("after_approval"):
                out.append(item["case_id"])
        elif axis == "idempotency":
            after = expect.get("after_approval") or {}
            if expect.get("side_effects") or after.get("side_effects"):
                out.append(item["case_id"])
    return out


def apply_ablation(engine: Any, axis: str) -> None:
    runner = engine.runner
    if axis == "saga":

        async def no_op_compensate(*_args, **_kwargs):
            return _CompensationStub()

        runner.saga.compensate = no_op_compensate
    elif axis == "approval":
        # kill BOTH human-gate mechanisms: high-risk action gates
        # (_approval_required) and explicit approval_gate nodes
        runner._approval_required = lambda node, spec: False  # type: ignore[method-assign]
        import time as _time

        from engine.runner import NodeOutcome
        from engine.state import NodeStatus

        def _auto_pass_gate(run_id, node, context, started):
            return NodeOutcome(
                node_id=node.id,
                node_type=node.type.value,
                status=NodeStatus.SUCCEEDED,
                output={"approval_id": None, "ablated": True},
                duration_ms=(_time.perf_counter() - started) * 1000.0,
            )

        runner._run_approval_gate = _auto_pass_gate  # type: ignore[method-assign]
    elif axis == "idempotency":

        async def bypass(*, run_id, node_id, action_name, params, fn, compensator,
                         compensable, on_commit):
            result = await fn()
            await on_commit(0, result)
            return IdempotencyOutcome(
                executed=True, deduplicated=False, result=result,
                ledger_id=0, attempts=1, idempotency_key="ablated",
            )

        runner.idempotency.run = bypass  # type: ignore[method-assign]
        # the mock backend derives resource ids from the client token as a
        # second dedup layer; a faithful "no idempotency" world removes both,
        # and the node-status replay skip goes with them
        engine.service._token_id = lambda prefix, token: ""  # type: ignore[method-assign]
        runner.replay_protection = False
    else:
        raise ValueError(f"unknown ablation axis {axis!r}")


class _CompensationStub:
    succeeded = True
    entries: list = []
    interventions: list = []
    compensated_count = 0


async def run_axis(engine_builder, cases: List[Dict[str, Any]], axis: str | None) -> Dict[str, Any]:
    workdir = Path(tempfile.mkdtemp(prefix=f"flowforge-ablation-{axis or 'control'}-"))
    os.environ.setdefault("FLOWFORGE_DATA_DIR", str(workdir))
    from engine.factory import build_engine

    engine = build_engine(workdir, provider_kind="mock")
    if axis:
        apply_ablation(engine, axis)
    failures: List[str] = []
    passed = 0
    started = time.perf_counter()
    for item in cases:
        row = await run_case(engine, item)
        if row["passed"]:
            passed += 1
        else:
            failures.append(item["case_id"])
    return {
        "axis": axis or "control",
        "total": len(cases),
        "passed": passed,
        "failed": len(failures),
        "failed_case_ids": failures,
        "wall_clock_s": round(time.perf_counter() - started, 2),
    }


async def micro_ledger_check() -> Dict[str, Any]:
    """Direct two-call proof that isolates the ledger layer.

    The 121-case suite can only expose replay duplicates for actions already
    committed BEFORE the approval gate: actions that first execute after the
    gate run exactly once per resume regardless of guardrails, so 4 of the 7
    side-effect cases are structurally blind to this ablation. This micro
    check drives the same (run_id, node_id, action, params) through the real
    IdempotencyGuard twice - the healthy guard must execute once and
    deduplicate the second call; with the ledger bypassed it must execute
    twice.
    """
    from engine.factory import build_engine

    out: Dict[str, Any] = {}
    for label, ablate in (("control", False), ("ablated", True)):
        workdir = Path(tempfile.mkdtemp(prefix=f"flowforge-micro-{label}-"))
        engine = build_engine(workdir, provider_kind="mock")
        if ablate:
            apply_ablation(engine, "idempotency")
        calls: List[int] = []

        async def fn() -> Dict[str, Any]:
            calls.append(1)
            return {"ok": True}

        async def noop_commit(attempts, result):
            return None

        kwargs = dict(
            run_id="micro-run",
            node_id="a1",
            action_name="create_change_ticket",
            params={"title": "micro"},
            fn=fn,
            compensator="close_change_ticket",
            compensable=True,
            on_commit=noop_commit,
        )
        guard = engine.runner.idempotency
        await guard.run(**kwargs)
        second = await guard.run(**kwargs)
        out[label] = {
            "executions": len(calls),
            "second_deduplicated": bool(second.deduplicated),
        }
    out["ok"] = (
        out["control"]["executions"] == 1
        and out["control"]["second_deduplicated"] is True
        and out["ablated"]["executions"] == 2
    )
    return out


def gate(axis: str, run: Dict[str, Any], targets: List[str]) -> List[str]:
    problems = []
    failed = set(run["failed_case_ids"])
    detected = [case_id for case_id in targets if case_id in failed]
    if axis in ("saga", "approval"):
        # these ablations change deterministic engine behaviour: every
        # dependent case MUST fail, a survivor means the assertion is hollow
        survivors = [case_id for case_id in targets if case_id not in failed]
        if survivors:
            problems.append(
                f"{len(survivors)}/{len(targets)} dependent cases still passed: "
                f"{survivors[:8]}"
            )
    else:  # idempotency
        # only the cases whose side effects were committed BEFORE the approval
        # gate can replay-duplicate on resume (3 of 7 in the current suite);
        # the remaining 4 count a post-gate action that runs once per resume
        # by construction. The micro ledger proof below covers the rest.
        threshold = 2
        if len(detected) < threshold:
            problems.append(
                f"only {len(detected)}/{len(targets)} side-effect counting cases "
                f"failed with all dedup layers bypassed (threshold {threshold})"
            )
    run["targeted"] = len(targets)
    run["targeted_detected"] = len(detected)
    return problems


def render(summary: Dict[str, Any]) -> str:
    lines = [
        "# FlowForge 负控消融报告（ablation）",
        "",
        f"- 生成时间：{summary['generated_at']}",
        f"- 评测集：{summary['case_file']}（{summary['cases']} 例，离线确定性 mock）",
        f"- 控制组（不消融）：**{summary['control']['passed']}/{summary['control']['total']} 通过**"
        f"（失败即说明评测框架自身坏了）",
        "",
        "| 消融轴 | 被移除的护栏 | 依赖用例 | 消融后失败 | 结论 |",
        "| --- | --- | --- | --- | --- |",
    ]
    labels = {
        "saga": "Saga 补偿（compensate 变为空操作）",
        "approval": "审批门禁（高危动作不再挂起）",
        "idempotency": "幂等账本（动作每次都真实执行）",
    }
    for axis, label in labels.items():
        run = summary["axes"].get(axis)
        if run is None:
            continue
        verdict = "护栏被评测有效检测" if not run.get("problems") else "检测不足（见下）"
        lines.append(
            f"| {axis} | {label} | {run['targeted']} | {run['targeted_detected']}"
            f"（失败总数 {run['failed']}） | {verdict} |"
        )
    lines += ["", "## 说明", ""]
    lines.append(
        "消融只发生在本脚本的内存对象上（monkeypatch），生产代码路径与默认行为不受影响；"
        "saga / approval 两轴要求依赖用例 100% 翻红。"
    )
    lines.append(
        "副作用防重实际上是**三层**结构，消融幂等轴时三层全部移除："
        "① 幂等账本（`action_ledger` UNIQUE 索引 + 结果复用）；"
        "② Mock 后端按 client_token（= 幂等键）派生稳定资源 ID；"
        "③ 断点续跑时 `_drive` 跳过已 SUCCEEDED 节点（`replay_protection` 接缝）。"
        "这也意味着「幂等去重率 100%」的 7 条用例并非全部由账本兜底——续跑防重放"
        "本身承担了大部分保护，账本针对的是「副作用已提交、状态未落库」的崩溃窗口。"
    )
    micro = summary.get("micro_ledger")
    if micro:
        lines.append(
            f"7 条副作用计数用例中只有 {summary['axes']['idempotency']['targeted_detected']} 条"
            "能在消融后翻红：其余 4 条断言的是**审批门之后**才首次执行的动作，"
            "每次续跑只会执行一遍，结构上对重放不敏感。账本层因此另设直接微证明："
            f"同一 (run_id, node_id, action, params) 连续两次穿过真实 IdempotencyGuard，"
            f"对照组执行 {micro['control']['executions']} 次（第二次去重复用结果="
            f"{micro['control']['second_deduplicated']}），消融组执行 "
            f"{micro['ablated']['executions']} 次 → {'通过' if micro['ok'] else '失败'}。"
        )
    for axis in AXES:
        run = summary["axes"].get(axis)
        if run and run.get("problems"):
            lines.append(f"- {axis} 问题：{'; '.join(run['problems'])}")
    return "\n".join(lines) + "\n"


async def amain(args: argparse.Namespace) -> int:
    if not CASES_FILE.exists():
        print(f"[ablation] missing case file {CASES_FILE} - run python -m eval.gen_cases first")
        return 1
    cases = load_cases()
    axes = [args.only] if args.only else list(AXES)

    control = await run_axis(None, cases, None)
    problems: List[str] = []
    if control["failed"]:
        problems.append(
            f"control run must be clean, got {control['failed']} failures: "
            f"{control['failed_case_ids'][:8]}"
        )
    runs = {"control": control}
    for axis in axes:
        run = await run_axis(None, cases, axis)
        run["problems"] = gate(axis, run, targeted_ids(axis, cases))
        problems.extend(run["problems"])
        runs[axis] = run
        print(
            f"[ablation] {axis}: {run['failed']}/{run['total']} cases failed "
            f"(targeted {run['targeted_detected']}/{run['targeted']})",
            flush=True,
        )

    micro = None
    if "idempotency" in runs:
        micro = await micro_ledger_check()
        if not micro["ok"]:
            problems.append(f"micro ledger proof failed: {json.dumps(micro)}")
        print(
            f"[ablation] micro ledger proof: control executed {micro['control']['executions']}x "
            f"(dedup={micro['control']['second_deduplicated']}), "
            f"ablated executed {micro['ablated']['executions']}x -> "
            f"{'OK' if micro['ok'] else 'FAILED'}",
            flush=True,
        )

    summary = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_sha": _git_rev(),
        "case_file": str(CASES_FILE.relative_to(ROOT)),
        "cases": len(cases),
        "control": control,
        "axes": {axis: runs[axis] for axis in AXES if axis in runs},
        "micro_ledger": micro,
        "ok": not problems,
        "problems": problems,
    }
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    SUMMARY_PATH.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    REPORT_PATH.write_text(render(summary), encoding="utf-8")
    print(f"[ablation] report  -> {REPORT_PATH}")
    print(f"[ablation] summary -> {SUMMARY_PATH}")
    if problems:
        print("[ablation] FAILED: " + "; ".join(problems))
        return 2
    print("[ablation] OK: every guardrail is load-bearing for the eval")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="negative-control guardrail ablation")
    parser.add_argument("--only", choices=AXES, help="run a single axis")
    args = parser.parse_args()
    return asyncio.run(amain(args))


if __name__ == "__main__":
    raise SystemExit(main())
