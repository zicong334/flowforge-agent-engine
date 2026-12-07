"""Quota aware continuation helper for the FlowForge agent engine.

The desktop session can hit its rolling five hour token quota. When that
happens the remaining build steps must survive the interruption, so this
script keeps a phase ledger on disk and picks the work up again as soon as
the quota is available.

    python scripts/continue_after_quota.py status
        show which phases are complete and what is still missing

    python scripts/continue_after_quota.py plan
        print the commands that still have to run

    python scripts/continue_after_quota.py continue
        run the remaining verification steps (pytest, benchmark, acceptance)

    python scripts/continue_after_quota.py watch --interval 300
        poll until the quota probe succeeds, then continue automatically

The quota probe is an external command (scripts/quota_probe.cmd on Windows,
scripts/quota_probe.sh elsewhere). It exits with code 0 when the quota is
available. Without a probe the script assumes the quota is available.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT = Path(__file__).resolve().parent.parent
LEDGER = ROOT / ".tmp" / "continuation_state.json"

PHASES: List[Dict[str, Any]] = [
    {
        "id": 1,
        "name": "workflow DSL / DAG orchestration and state persistence",
        "markers": [
            "engine/dsl.py",
            "engine/dag.py",
            "engine/store.py",
            "engine/runner.py",
            "llm/base.py",
        ],
    },
    {
        "id": 2,
        "name": "action executor, idempotency, saga compensation and approval gates",
        "markers": [
            "actions/registry.py",
            "actions/mock_service.py",
            "guards/idempotency.py",
            "guards/saga.py",
        ],
    },
    {
        "id": 3,
        "name": "evaluation suite and concurrency tests",
        "markers": [
            "data/eval/workflow_cases.jsonl",
            "eval/run_benchmark.py",
            "tests/test_saga_compensation.py",
        ],
    },
    {
        "id": 4,
        "name": "FastAPI backend, console, one command acceptance and documentation",
        "markers": ["api/main.py", "ui/index.html", "acceptance.py", "README.md"],
    },
]

VERIFY_STEPS = [
    {"id": "pytest", "command": [sys.executable, "-m", "pytest", "tests", "-q"], "phase": 3},
    {"id": "benchmark", "command": [sys.executable, "-m", "eval.run_benchmark"], "phase": 3},
    {"id": "acceptance", "command": [sys.executable, "acceptance.py"], "phase": 4},
]


def phase_status() -> List[Dict[str, Any]]:
    status: List[Dict[str, Any]] = []
    for phase in PHASES:
        missing = [marker for marker in phase["markers"] if not (ROOT / marker).exists()]
        status.append(
            {
                "phase": phase["id"],
                "name": phase["name"],
                "complete": not missing,
                "missing": missing,
            }
        )
    return status


def write_ledger(payload: Dict[str, Any]) -> None:
    LEDGER.parent.mkdir(parents=True, exist_ok=True)
    LEDGER.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def read_ledger() -> Dict[str, Any]:
    if LEDGER.exists():
        try:
            return json.loads(LEDGER.read_text(encoding="utf-8"))
        except ValueError:
            pass
    return {"runs": []}


def quota_available(probe: Optional[str]) -> Dict[str, Any]:
    """Ask the external probe whether the session quota is usable again."""
    if not probe:
        return {"available": True, "detail": "no probe configured"}
    command = probe
    if os.name == "nt" and not probe.endswith((".cmd", ".bat", ".exe")):
        command = probe + ".cmd"
    elif os.name != "nt" and not probe.endswith(".sh"):
        command = probe + ".sh"
    try:
        proc = subprocess.run(
            command,
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=60,
            shell=(os.name == "nt"),
        )
    except Exception as exc:  # noqa: BLE001
        return {"available": False, "detail": "probe failed: " + str(exc)}
    return {
        "available": proc.returncode == 0,
        "returncode": proc.returncode,
        "stdout": (proc.stdout or "")[-2000:],
        "stderr": (proc.stderr or "")[-2000:],
    }


def run_step(step: Dict[str, Any]) -> Dict[str, Any]:
    started = time.perf_counter()
    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    env.setdefault("PYTHONIOENCODING", "utf-8")
    try:
        proc = subprocess.run(
            step["command"],
            cwd=str(ROOT),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=1800,
        )
        return {
            "id": step["id"],
            "command": " ".join(step["command"]),
            "returncode": proc.returncode,
            "ok": proc.returncode == 0,
            "duration_s": round(time.perf_counter() - started, 2),
            "output_tail": ((proc.stdout or "") + (proc.stderr or ""))[-2000:],
        }
    except subprocess.TimeoutExpired:
        return {
            "id": step["id"],
            "command": " ".join(step["command"]),
            "returncode": None,
            "ok": False,
            "duration_s": round(time.perf_counter() - started, 2),
            "output_tail": "timed out",
        }


def continue_work(only: Optional[str] = None) -> Dict[str, Any]:
    phases = phase_status()
    results: List[Dict[str, Any]] = []
    for step in VERIFY_STEPS:
        if only and step["id"] != only:
            continue
        phase_complete = next(
            (item["complete"] for item in phases if item["phase"] == step["phase"]), False
        )
        if not phase_complete:
            results.append(
                {"id": step["id"], "skipped": True, "reason": "phase is not implemented yet"}
            )
            continue
        print("[continue] running " + step["id"] + " ...", flush=True)
        outcome = run_step(step)
        print("[continue] " + step["id"] + " -> " + str(outcome["ok"]), flush=True)
        results.append(outcome)
    ledger = read_ledger()
    ledger["runs"].append({"ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "results": results})
    write_ledger(ledger)
    return {"phases": phases, "results": results}


def cmd_status(args: argparse.Namespace) -> int:
    phases = phase_status()
    payload = {
        "phases": phases,
        "complete": all(item["complete"] for item in phases),
        "remaining": [item["phase"] for item in phases if not item["complete"]],
        "ledger": str(LEDGER),
    }
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0 if payload["complete"] else 2


def cmd_plan(args: argparse.Namespace) -> int:
    phases = phase_status()
    plan = []
    for step in VERIFY_STEPS:
        phase_complete = next(
            (item["complete"] for item in phases if item["phase"] == step["phase"]), False
        )
        plan.append(
            {
                "id": step["id"],
                "command": " ".join(step["command"]),
                "ready": phase_complete,
            }
        )
    print(json.dumps({"plan": plan}, ensure_ascii=False, indent=2))
    return 0


def cmd_continue(args: argparse.Namespace) -> int:
    probe = quota_available(args.probe)
    if not probe["available"]:
        print(
            json.dumps(
                {
                    "continued": False,
                    "reason": "quota is not available yet",
                    "probe": probe,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 3
    outcome = continue_work(args.only)
    ok = all(item.get("ok") for item in outcome["results"] if "skipped" not in item)
    print(json.dumps({"continued": ok, **outcome}, ensure_ascii=False, indent=2))
    return 0 if ok else 1


def cmd_watch(args: argparse.Namespace) -> int:
    print("[continue] watching for the quota (interval " + str(args.interval) + "s)", flush=True)
    while True:
        probe = quota_available(args.probe)
        if probe["available"]:
            print("[continue] quota is back, continuing", flush=True)
            outcome = continue_work(args.only)
            ok = all(item.get("ok") for item in outcome["results"] if "skipped" not in item)
            print(json.dumps({"continued": ok, **outcome}, ensure_ascii=False, indent=2))
            return 0 if ok else 1
        print("[continue] quota still unavailable: " + str(probe.get("detail", "")), flush=True)
        time.sleep(max(30, args.interval))


def main() -> int:
    parser = argparse.ArgumentParser(description="FlowForge quota aware continuation helper")
    parser.add_argument(
        "--probe", default=os.getenv("FLOWFORGE_QUOTA_PROBE"), help="quota probe command"
    )
    parser.add_argument("--only", help="run a single verification step")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("status", help="show the phase ledger").set_defaults(func=cmd_status)
    sub.add_parser("plan", help="print the remaining steps").set_defaults(func=cmd_plan)
    sub.add_parser("continue", help="run the remaining verification steps").set_defaults(
        func=cmd_continue
    )
    watch = sub.add_parser("watch", help="poll the quota and continue when it is back")
    watch.add_argument("--interval", type=int, default=300)
    watch.set_defaults(func=cmd_watch)

    args = parser.parse_args()
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
