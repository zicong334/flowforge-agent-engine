"""Command line interface for the FlowForge agent engine.

    python -m engine.cli templates
    python -m engine.cli run --template standard_change_release --input env=prod
    python -m engine.cli list
    python -m engine.cli show <run_id>
    python -m engine.cli approve <run_id>            # approves the pending gate
    python -m engine.cli reject <run_id> [approval_id]
    python -m engine.cli resume <run_id>
    python -m engine.cli serve --port 8000
    python -m engine.cli bench --real-llm

Every command prints JSON so it can be piped into other tools.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from actions.faults import FaultInjector
from engine.dsl import load_workflow
from engine.errors import ConcurrentApprovalError
from engine.factory import build_engine

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DATA_DIR = PROJECT_ROOT / ".tmp" / "flowforge"


def _engine(args: argparse.Namespace):
    data_dir = args.data_dir or os.getenv("FLOWFORGE_DATA_DIR", str(DEFAULT_DATA_DIR))
    return build_engine(data_dir, provider_kind=args.provider)


def _parse_inputs(values: Optional[List[str]]) -> Dict[str, Any]:
    inputs: Dict[str, Any] = {}
    for item in values or []:
        if "=" not in item:
            raise SystemExit("invalid --input " + repr(item) + ", expected key=value")
        key, value = item.split("=", 1)
        inputs[key.strip()] = value.strip()
    return inputs


def _parse_faults(values: Optional[List[str]]) -> List[Dict[str, Any]]:
    faults: List[Dict[str, Any]] = []
    for item in values or []:
        parts = item.split(":")
        if len(parts) < 2:
            raise SystemExit("invalid --fault " + repr(item) + ", expected kind:target[:times]")
        spec: Dict[str, Any] = {"kind": parts[0], "target": parts[1]}
        if len(parts) > 2:
            spec["times"] = int(parts[2])
        faults.append(spec)
    return faults


def _emit(payload: Any) -> int:
    print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
    return 0


def cmd_templates(args: argparse.Namespace) -> int:
    engine = _engine(args)
    return _emit({"templates": engine.list_templates()})


def cmd_run(args: argparse.Namespace) -> int:
    engine = _engine(args)
    if args.file:
        workflow = load_workflow(args.file)
    elif args.template:
        workflow = engine.load_template(args.template)
    else:
        raise SystemExit("either --template or --file is required")
    injector = FaultInjector.from_config(_parse_faults(args.fault))
    result = asyncio.run(
        engine.runner.start(workflow, _parse_inputs(args.input), injector=injector)
    )
    return _emit(
        {
            "run_id": result.run_id,
            "status": result.status.value,
            "nodes": [
                {"id": item["node_id"], "status": item["status"], "duration_ms": item["duration_ms"]}
                for item in result.nodes
            ],
            "approvals": [
                {"approval_id": item["approval_id"], "status": item["status"]}
                for item in result.approvals
            ],
            "compensations": [
                {"action": item["action_name"], "status": item["status"]}
                for item in result.compensations
            ],
            "interventions": result.interventions,
        }
    )


def cmd_list(args: argparse.Namespace) -> int:
    engine = _engine(args)
    rows = engine.store.list_runs(limit=args.limit)
    return _emit(
        {
            "runs": [
                {
                    "run_id": row["run_id"],
                    "workflow_id": row["workflow_id"],
                    "status": row["status"],
                    "created_at": row["created_at"],
                }
                for row in rows
            ]
        }
    )


def cmd_show(args: argparse.Namespace) -> int:
    engine = _engine(args)
    result = engine.runner.result(args.run_id)
    return _emit(result.to_dict())


def _decide(args: argparse.Namespace, decision: str) -> int:
    engine = _engine(args)
    approvals = engine.runner.approvals.list(args.run_id)
    pending = [item for item in approvals if item.status == "PENDING"]
    if not pending:
        raise SystemExit("run " + args.run_id + " has no pending approval")
    if args.approval_id:
        target = next((item for item in pending if item.approval_id == args.approval_id), None)
        if target is None:
            raise SystemExit("approval " + args.approval_id + " is not pending")
    else:
        target = pending[0]
    try:
        result = asyncio.run(
            engine.runner.decide_approval(
                args.run_id, target.approval_id, decision, actor=args.actor, comment=args.comment
            )
        )
    except ConcurrentApprovalError as exc:
        return _emit({"error": str(exc), "run_id": args.run_id})
    return _emit(
        {
            "run_id": result.run_id,
            "status": result.status.value,
            "decision": decision,
            "compensations": [
                {"action": item["action_name"], "status": item["status"]}
                for item in result.compensations
            ],
            "interventions": result.interventions,
        }
    )


def cmd_approve(args: argparse.Namespace) -> int:
    return _decide(args, "APPROVED")


def cmd_reject(args: argparse.Namespace) -> int:
    return _decide(args, "REJECTED")


def cmd_resume(args: argparse.Namespace) -> int:
    engine = _engine(args)
    result = asyncio.run(engine.runner.resume(args.run_id))
    return _emit(
        {
            "run_id": result.run_id,
            "status": result.status.value,
            "nodes": [
                {"id": item["node_id"], "status": item["status"]} for item in result.nodes
            ],
            "compensations": [
                {"action": item["action_name"], "status": item["status"]}
                for item in result.compensations
            ],
        }
    )


def cmd_serve(args: argparse.Namespace) -> int:
    import uvicorn

    os.environ.setdefault("FLOWFORGE_DATA_DIR", args.data_dir or str(DEFAULT_DATA_DIR))
    os.environ.setdefault("FLOWFORGE_PROVIDER", args.provider)
    uvicorn.run("api.main:app", host=args.host, port=args.port, log_level=args.log_level)
    return 0


def cmd_bench(args: argparse.Namespace) -> int:
    cmd = [sys.executable, "-m", "eval.run_benchmark"]
    if args.real_llm:
        cmd.append("--real-llm")
    proc = subprocess.run(cmd, cwd=str(PROJECT_ROOT))
    return proc.returncode


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="flowforge", description="FlowForge agent engine CLI")
    parser.add_argument("--data-dir", default=None, help="runtime data directory")
    parser.add_argument(
        "--provider",
        default=os.getenv("FLOWFORGE_PROVIDER", "auto"),
        choices=["auto", "mock", "real"],
        help="LLM backend",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("templates", help="list the built-in workflow templates").set_defaults(
        func=cmd_templates
    )

    run_parser = sub.add_parser("run", help="start a workflow run")
    run_parser.add_argument("--template", help="template id")
    run_parser.add_argument("--file", help="path to a JSON/YAML workflow document")
    run_parser.add_argument("--input", action="append", help="key=value input")
    run_parser.add_argument("--fault", action="append", help="kind:target[:times] fault")
    run_parser.set_defaults(func=cmd_run)

    list_parser = sub.add_parser("list", help="list recent runs")
    list_parser.add_argument("--limit", type=int, default=20)
    list_parser.set_defaults(func=cmd_list)

    show_parser = sub.add_parser("show", help="show one run")
    show_parser.add_argument("run_id")
    show_parser.set_defaults(func=cmd_show)

    approve_parser = sub.add_parser("approve", help="approve a pending gate")
    approve_parser.add_argument("run_id")
    approve_parser.add_argument("approval_id", nargs="?")
    approve_parser.add_argument("--actor", default="cli")
    approve_parser.add_argument("--comment", default="approved from the cli")
    approve_parser.set_defaults(func=cmd_approve)

    reject_parser = sub.add_parser("reject", help="reject a pending gate")
    reject_parser.add_argument("run_id")
    reject_parser.add_argument("approval_id", nargs="?")
    reject_parser.add_argument("--actor", default="cli")
    reject_parser.add_argument("--comment", default="rejected from the cli")
    reject_parser.set_defaults(func=cmd_reject)

    resume_parser = sub.add_parser("resume", help="resume an interrupted run")
    resume_parser.add_argument("run_id")
    resume_parser.set_defaults(func=cmd_resume)

    serve_parser = sub.add_parser("serve", help="serve the API and the console")
    serve_parser.add_argument("--host", default="127.0.0.1")
    serve_parser.add_argument("--port", type=int, default=8000)
    serve_parser.add_argument("--log-level", default="info")
    serve_parser.set_defaults(func=cmd_serve)

    bench_parser = sub.add_parser("bench", help="run the evaluation suite")
    bench_parser.add_argument("--real-llm", action="store_true")
    bench_parser.set_defaults(func=cmd_bench)

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
