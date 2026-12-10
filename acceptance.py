"""One command acceptance for the FlowForge agent engine.

    python acceptance.py            # run every gate
    python acceptance.py --quick    # skip the pytest + benchmark steps

The script performs four independent gates:

    1. schema      the persistent store creates every table in WAL mode
    2. unit tests  the full pytest suite (including the concurrency tests)
    3. benchmark   the 121 case evaluation suite writes its report
    4. api e2e     a live uvicorn server: trigger -> suspend on approval ->
                   approve (success) and reject (rollback)

The result is printed as JSON and stored in
docs/evaluation/acceptance_summary.json.
"""
from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import time
import traceback
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

SUMMARY_PATH = ROOT / "docs" / "evaluation" / "acceptance_summary.json"
BENCHMARK_REPORT = ROOT / "docs" / "evaluation" / "benchmark_report.md"
BENCHMARK_SUMMARY = ROOT / "docs" / "evaluation" / "benchmark_summary.json"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _display(path: str) -> str:
    """Repo-relative path for the published summary.

    The summary is committed, so it must not leak the local disk layout: a path
    inside the repository is written relative to the repository root, and
    anything else is reduced to its file name.
    """
    try:
        return str(Path(path).resolve().relative_to(ROOT))
    except ValueError:
        return Path(path).name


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


def _failure_report(
    proc: subprocess.CompletedProcess,
    stdout_chars: int = 4000,
    stderr_chars: int = 2000,
) -> str:
    """Readable failure text for a subprocess.

    Joining a *string* with a newline separator would explode it into one
    character per line, which is what the previous version did.
    """
    parts: List[str] = []
    if proc.stdout:
        parts.append("--- stdout ---")
        parts.append(proc.stdout[-stdout_chars:])
    if proc.stderr:
        parts.append("--- stderr ---")
        parts.append(proc.stderr[-stderr_chars:])
    return "\n".join(parts)


def _run(cmd: List[str], env: Optional[Dict[str, str]] = None, timeout: int = 900) -> subprocess.CompletedProcess:
    merged = dict(os.environ)
    merged["PYTHONPATH"] = str(ROOT) + os.pathsep + merged.get("PYTHONPATH", "")
    merged.setdefault("PYTHONIOENCODING", "utf-8")
    if env:
        merged.update(env)
    return subprocess.run(
        cmd,
        cwd=str(ROOT),
        env=merged,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
    )


# --------------------------------------------------------------------- gates
def gate_schema() -> Dict[str, Any]:
    """The store must create every table in WAL mode."""
    import tempfile

    from engine.factory import build_engine

    with tempfile.TemporaryDirectory(prefix="flowforge-accept-") as tmp:
        engine = build_engine(tmp, provider_kind="mock")
        tables = engine.store.table_names()
        journal = engine.store.journal_mode()
        busy = engine.store.busy_timeout()
        required = {
            "workflow_runs",
            "node_executions",
            "action_ledger",
            "compensation_log",
            "approvals",
        }
        missing = sorted(required - set(tables))
        if missing:
            raise AssertionError(f"missing tables: {missing}")
        if journal.lower() != "wal":
            raise AssertionError(f"expected WAL mode, got {journal}")
        if busy <= 0:
            raise AssertionError("busy_timeout must be configured")
        # the idempotency guarantee is a UNIQUE index, not just a column
        unique_key_indexes: List[str] = []
        with engine.store.session() as conn:
            for index in conn.execute("PRAGMA index_list('action_ledger')").fetchall():
                if int(index[2]) != 1:
                    continue
                quoted = chr(34) + str(index[1]).replace(chr(34), chr(34) * 2) + chr(34)
                columns = [
                    row[2] for row in conn.execute(f"PRAGMA index_info({quoted})").fetchall()
                ]
                if columns == ["idempotency_key"]:
                    unique_key_indexes.append(str(index[1]))
        if not unique_key_indexes:
            raise AssertionError(
                "action_ledger has no UNIQUE index on idempotency_key"
            )
        engine.store.close()
        engine.service.close()
    return {
        "tables": sorted(tables),
        "journal_mode": journal,
        "busy_timeout_ms": busy,
        "required_tables_present": True,
        "idempotency_unique_indexes": unique_key_indexes,
    }


def gate_pytest() -> Dict[str, Any]:
    """The whole pytest suite has to pass."""
    proc = _run([sys.executable, "-m", "pytest", "tests", "-q"])
    tail = (proc.stdout or "").strip().splitlines()[-12:]
    if proc.returncode != 0:
        raise AssertionError("pytest failed:\n" + _failure_report(proc))
    return {
        "command": f"{_display(sys.executable)} -m pytest tests -q",
        "returncode": proc.returncode,
        "output_tail": tail,
    }


def gate_benchmark() -> Dict[str, Any]:
    """The evaluation suite must produce a report and a summary."""
    proc = _run([sys.executable, "-m", "eval.run_benchmark"])
    if proc.returncode != 0:
        raise AssertionError("benchmark failed:\n" + _failure_report(proc))
    if not BENCHMARK_REPORT.exists() or not BENCHMARK_SUMMARY.exists():
        raise AssertionError("the benchmark did not write its report")
    summary = json.loads(BENCHMARK_SUMMARY.read_text(encoding="utf-8"))
    if summary["total"] < 120:
        raise AssertionError(f"expected at least 120 cases, got {summary['total']}")
    if summary["end_to_end_pass_rate"] < 0.95:
        raise AssertionError(f"pass rate too low: {summary['end_to_end_pass_rate']}")
    band = summary["case_taxonomy"]["hard_boundary_ratio"]
    if not (0.20 <= band <= 0.25):
        raise AssertionError(f"hard boundary ratio {band} outside 20%-25%")
    return {
        "command": f"{_display(sys.executable)} -m eval.run_benchmark",
        "returncode": proc.returncode,
        "total_cases": summary["total"],
        "end_to_end_pass_rate": summary["end_to_end_pass_rate"],
        "system_success_rate": summary["system_success_rate"],
        "routing_accuracy": summary["routing_accuracy"],
        "retry_recovery_rate": summary["retry_recovery_rate"],
        "rollback_success_rate": summary["rollback_success_rate"],
        "idempotency_dedupe_rate": summary["idempotency_dedupe_rate"],
        "approval_interception_rate": summary["approval_interception_rate"],
        "node_duration_p50_ms": summary["node_duration_ms"]["p50"],
        "node_duration_p95_ms": summary["node_duration_ms"]["p95"],
        "hard_boundary_ratio": band,
        "report": str(BENCHMARK_REPORT.relative_to(ROOT)),
    }


def gate_api_e2e() -> Dict[str, Any]:
    """Start a real uvicorn server and drive a full approval round trip."""
    import shutil
    import tempfile

    import httpx

    runtime_root = ROOT / ".tmp"
    runtime_root.mkdir(parents=True, exist_ok=True)
    tmp = tempfile.mkdtemp(prefix="flowforge-api-", dir=str(runtime_root))

    class _TempDir:
        """Cleanup context that tolerates Windows file locks."""

        def __enter__(self):
            return tmp

        def __exit__(self, *exc):
            shutil.rmtree(tmp, ignore_errors=True)

    with _TempDir():
        port = _free_port()
        env = {
            "FLOWFORGE_DATA_DIR": tmp,
            "FLOWFORGE_PROVIDER": "mock",
        }
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "api.main:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--log-level",
                "warning",
            ],
            cwd=str(ROOT),
            env={**os.environ, **env, "PYTHONPATH": str(ROOT), "PYTHONIOENCODING": "utf-8"},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        base = f"http://127.0.0.1:{port}"
        try:
            client = httpx.Client(base_url=base, timeout=30.0)

            def call(method: str, path: str, **kwargs: Any) -> httpx.Response:
                started = time.perf_counter()
                try:
                    response = client.request(method, path, **kwargs)
                except Exception as exc:  # noqa: BLE001
                    raise AssertionError(
                        f"{method} {path} failed after {time.perf_counter() - started:.1f}s "
                        f"({type(exc).__name__}: {exc})"
                    ) from exc
                return response

            deadline = time.time() + 45
            healthy = False
            while time.time() < deadline:
                if proc.poll() is not None:
                    raise AssertionError(f"the server exited early: {proc.stdout.read()[-2000:]}")
                try:
                    if client.get("/health").status_code == 200:
                        healthy = True
                        break
                except httpx.HTTPError:
                    time.sleep(0.4)
            if not healthy:
                raise AssertionError("the server did not become healthy in time")

            health = call("GET", "/health").json()
            templates = call("GET", "/api/templates").json()["templates"]
            if len(templates) < 3:
                raise AssertionError("the three preset templates must be exposed")

            # --- 1) trigger the canary template, it must suspend on the gate
            started_response = call(
                "POST",
                "/api/runs",
                json={
                    "workflow_id": "canary_rollout_high_risk",
                    "inputs": {"env": "prod", "version": "v3"},
                },
            )
            if started_response.status_code != 200:
                raise AssertionError(
                    f"run start failed: {started_response.status_code} {started_response.text[:400]}"
                )
            run = started_response.json()["run"]
            run_id = run["run_id"]
            if run["status"] != "WAITING_APPROVAL":
                raise AssertionError(f"expected WAITING_APPROVAL, got {run['status']}")

            approvals = call("GET", f"/api/runs/{run_id}/approvals").json()["approvals"]
            pending = [item for item in approvals if item["status"] == "PENDING"]
            if not pending:
                raise AssertionError("no pending approval was created")

            # --- 2) approve, the run must finish
            approved = call(
                "POST",
                f"/api/runs/{run_id}/approvals/{pending[0]['approval_id']}",
                json={"decision": "APPROVED", "actor": "acceptance", "comment": "auto"},
            )
            if approved.status_code != 200:
                raise AssertionError(f"approval failed: {approved.status_code} {approved.text[:400]}")
            approved_run = approved.json()["run"]
            if approved_run["status"] != "SUCCEEDED":
                raise AssertionError(f"expected SUCCEEDED, got {approved_run['status']}")

            # --- 3) a second run, rejected -> saga rollback
            second = call(
                "POST",
                "/api/runs",
                json={
                    "workflow_id": "canary_rollout_high_risk",
                    "inputs": {"env": "prod", "version": "v4"},
                },
            ).json()["run"]
            second_approvals = call(
                "GET", f"/api/runs/{second['run_id']}/approvals"
            ).json()["approvals"]
            pending2 = [item for item in second_approvals if item["status"] == "PENDING"]
            rejected = call(
                "POST",
                f"/api/runs/{second['run_id']}/approvals/{pending2[0]['approval_id']}",
                json={"decision": "REJECTED", "actor": "acceptance", "comment": "auto reject"},
            )
            if rejected.status_code != 200:
                raise AssertionError(f"rejection failed: {rejected.status_code} {rejected.text[:400]}")
            rejected_run = rejected.json()["run"]
            if rejected_run["status"] != "ROLLED_BACK":
                raise AssertionError(f"expected ROLLED_BACK, got {rejected_run['status']}")

            # --- 4) a fault injected run must roll back as well
            faulted = call(
                "POST",
                "/api/runs",
                json={
                    "workflow_id": "auto_rollback_on_failure",
                    "inputs": {"env": "prod", "version": "v5"},
                    "faults": [
                        {
                            "kind": "business_error",
                            "target": "trigger_release_webhook",
                            "times": 1,
                        }
                    ],
                },
            ).json()["run"]
            if faulted["status"] != "ROLLED_BACK":
                raise AssertionError(f"expected ROLLED_BACK, got {faulted['status']}")

            # --- 5) an irreversible side effect must end in COMPENSATION_FAILED and
            #         its manual intervention list must survive a fresh GET
            irreversible = call(
                "POST",
                "/api/runs",
                json={
                    "workflow": {
                        "id": "acceptance_irreversible",
                        "nodes": [
                            {
                                "id": "plan",
                                "type": "planner_agent",
                                "requires": [],
                                "config": {
                                    "plan_steps": [
                                        {
                                            "id": "s1",
                                            "description": "预检",
                                            "target_action": "run_preflight_check",
                                        }
                                    ]
                                },
                            },
                            {
                                "id": "create_ticket",
                                "type": "action_node",
                                "requires": ["plan"],
                                "config": {
                                    "action": "create_change_ticket",
                                    "params": {"title": "acceptance"},
                                },
                            },
                            {
                                "id": "notify",
                                "type": "action_node",
                                "requires": ["create_ticket"],
                                "config": {
                                    "action": "send_oncall_alert",
                                    "params": {"message": "cannot be undone"},
                                },
                            },
                            {
                                "id": "release",
                                "type": "action_node",
                                "requires": ["notify"],
                                "config": {
                                    "action": "trigger_release_webhook",
                                    "approval_required": False,
                                    "params": {"version": "v2"},
                                },
                            },
                        ],
                        "edges": [],
                    },
                    "faults": [{"kind": "business_error", "target": "release", "times": 1}],
                },
            ).json()["run"]
            if irreversible["status"] != "COMPENSATION_FAILED":
                raise AssertionError(
                    f"expected COMPENSATION_FAILED, got {irreversible['status']}"
                )
            refetched = call("GET", f"/api/runs/{irreversible['run_id']}").json()
            interventions = refetched.get("interventions") or []
            if not interventions:
                raise AssertionError(
                    "GET /api/runs/{run_id} did not return the persisted manual "
                    "intervention list"
                )

            # --- 6) the benchmark summary must be reachable
            benchmark = call("GET", "/api/benchmark").json()
            client.close()
            return {
                "command": f"{_display(sys.executable)} -m uvicorn api.main:app --port {port}",
                "health": health["status"],
                "provider": health["provider"],
                "templates": [item["id"] for item in templates],
                "approved_run_status": approved_run["status"],
                "rejected_run_status": rejected_run["status"],
                "fault_injected_run_status": faulted["status"],
                "irreversible_run_status": irreversible["status"],
                "persisted_interventions": len(interventions),
                "benchmark_available": benchmark.get("available"),
            }
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:  # pragma: no cover
                proc.kill()
            # Windows releases the sqlite handles a moment after the process exits
            time.sleep(1.0)


GATES = [
    ("schema", gate_schema),
    ("pytest", gate_pytest),
    ("benchmark", gate_benchmark),
    ("api_e2e", gate_api_e2e),
]


def main() -> int:
    parser = argparse.ArgumentParser(description="FlowForge one command acceptance")
    parser.add_argument("--quick", action="store_true", help="only run the schema gate")
    parser.add_argument("--out", default=str(SUMMARY_PATH))
    args = parser.parse_args()

    gates = GATES[:1] if args.quick else GATES
    results: List[Dict[str, Any]] = []
    started = time.perf_counter()
    started_at = time.strftime("%Y-%m-%dT%H:%M:%S")

    for name, func in gates:
        print(f"[acceptance] {name} ...", flush=True)
        gate_started = time.perf_counter()
        try:
            detail = func()
            status = "passed"
            error = None
        except Exception as exc:  # noqa: BLE001 - the gate result is the payload
            status = "failed"
            detail = {}
            error = f"{type(exc).__name__}: {exc}"
            print(f"[acceptance] {name} FAILED: {error}", flush=True)
            traceback.print_exc()
        results.append(
            {
                "gate": name,
                "status": status,
                "duration_s": round(time.perf_counter() - gate_started, 3),
                "error": error,
                "detail": detail,
            }
        )

    summary = {
        "project": "FlowForge Agent Engine",
        "git_sha": _git_rev(),
        "python": sys.version.split()[0],
        "executable": _display(sys.executable),
        "started_at": started_at,
        "duration_s": round(time.perf_counter() - started, 3),
        "gates": results,
        "passed": all(item["status"] == "passed" for item in results),
    }

    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    print(f"[acceptance] summary -> {args.out}")
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
