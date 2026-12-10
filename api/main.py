"""FastAPI backend for the FlowForge agent engine.

Endpoints
---------
GET  /health                             liveness + engine capabilities
GET  /api/templates                      the three built-in workflow templates
GET  /api/templates/{template_id}        one template as a DSL document
POST /api/runs                           start a run (template id or custom DSL)
GET  /api/runs                           recent runs
GET  /api/runs/{run_id}                  run detail: nodes, timings, ledger, saga stack
GET  /api/runs/{run_id}/approvals        the approval records of a run
POST /api/runs/{run_id}/approvals/{id}   approve or reject a gate
POST /api/runs/{run_id}/resume           resume a paused / interrupted run
GET  /api/benchmark                      the latest benchmark summary
GET  /                                   the single page monitoring console

Security: when FLOWFORGE_SERVICE_TOKEN is set, every POST under /api/ must
carry the matching X-FlowForge-Token header (401 otherwise). With the
variable unset the service runs in dev mode without auth.
"""
from __future__ import annotations

import hmac
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from actions.faults import FaultInjector
from engine.dsl import load_workflow
from engine.errors import (
    ApprovalNotFoundError,
    ConcurrentApprovalError,
    DagValidationError,
    InvalidRunStateError,
    WorkflowValidationError,
)
from engine.factory import build_engine
from engine.runner import RunResult

PROJECT_ROOT = Path(__file__).resolve().parent.parent
UI_DIR = PROJECT_ROOT / "ui"
DATA_DIR = Path(os.getenv("FLOWFORGE_DATA_DIR", str(PROJECT_ROOT / ".tmp" / "flowforge")))
PROVIDER_KIND = os.getenv("FLOWFORGE_PROVIDER", "auto")
BENCHMARK_SUMMARY = PROJECT_ROOT / "docs" / "evaluation" / "benchmark_summary.json"
REAL_BENCHMARK_SUMMARY = (
    PROJECT_ROOT / "docs" / "evaluation" / "benchmark_summary_real_llm.json"
)

engine = build_engine(DATA_DIR, provider_kind=PROVIDER_KIND)


async def release_resources(target: Any) -> None:
    """Close the provider HTTP client and the sqlite handles of an engine.

    Shutdown must never raise, so every close is guarded. Exposed as a plain
    function so it can be tested against a throwaway engine.
    """
    provider = getattr(target, "provider", None)
    aclose = getattr(provider, "aclose", None)
    if aclose is not None:
        try:
            await aclose()
        except Exception:  # noqa: BLE001 - shutdown must never raise
            pass
    for closeable in (getattr(target, "store", None), getattr(target, "service", None)):
        close = getattr(closeable, "close", None)
        if close is None:
            continue
        try:
            close()
        except Exception:  # noqa: BLE001 - shutdown must never raise
            pass


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    """Release the provider HTTP client and the sqlite handles on shutdown."""
    try:
        yield
    finally:
        await release_resources(engine)


app = FastAPI(
    title="FlowForge Agent Engine",
    version="0.1.0",
    description="Multi-agent DAG orchestration, reliable action execution, Saga compensation and human approval gates.",
    lifespan=lifespan,
)

SERVICE_TOKEN_ENV = "FLOWFORGE_SERVICE_TOKEN"


def _required_token() -> Optional[str]:
    """The service token to enforce, or None when auth is disabled (dev mode)."""
    token = os.getenv(SERVICE_TOKEN_ENV, "").strip()
    return token or None


@app.middleware("http")
async def service_token_guard(request: Request, call_next):
    """All POST /api/* mutations require X-FlowForge-Token when a token is set.

    Reads, the console UI and /health stay public: operators must be able to
    watch a run even without credentials. Comparison is constant-time.
    """
    token = _required_token()
    if (
        token
        and request.method == "POST"
        and request.url.path.startswith("/api/")
    ):
        supplied = request.headers.get("x-flowforge-token", "")
        if not hmac.compare_digest(supplied, token):
            return JSONResponse(
                {"detail": "invalid or missing service token"}, status_code=401
            )
    return await call_next(request)


# --------------------------------------------------------------------- schemas
class RunRequest(BaseModel):
    workflow_id: Optional[str] = None
    workflow: Optional[Dict[str, Any]] = None
    workflow_yaml: Optional[str] = None
    inputs: Dict[str, Any] = Field(default_factory=dict)
    faults: List[Dict[str, Any]] = Field(default_factory=list)


class DecisionRequest(BaseModel):
    decision: str = Field(default="APPROVED", description="APPROVED or REJECTED")
    actor: str = Field(default="operator")
    comment: str = Field(default="")


# -------------------------------------------------------------------- helpers
def _topology(workflow_json: Dict[str, Any], nodes: List[Dict[str, Any]]) -> Dict[str, Any]:
    status_map = {item["node_id"]: item for item in nodes}
    items: List[Dict[str, Any]] = []
    for definition in workflow_json.get("nodes", []):
        node_id = definition.get("id")
        record = status_map.get(node_id, {})
        items.append(
            {
                "id": node_id,
                "type": definition.get("type"),
                "description": definition.get("description", ""),
                "requires": definition.get("requires", []),
                "when": definition.get("when"),
                "config": definition.get("config", {}),
                "status": record.get("status", "PENDING"),
                "duration_ms": record.get("duration_ms"),
                "started_at": record.get("started_at"),
                "finished_at": record.get("finished_at"),
                "error": record.get("error"),
                "error_type": record.get("error_type"),
                "output": record.get("output"),
            }
        )
    return {"nodes": items, "edges": workflow_json.get("edges", [])}


def _detail(run_id: str) -> Dict[str, Any]:
    row = engine.store.get_run(run_id)
    if row is None:
        raise HTTPException(status_code=404, detail=f"unknown run {run_id}")
    result = engine.runner.result(run_id)
    workflow_json = json.loads(row["workflow_json"])
    payload = result.to_dict()
    payload["dag"] = _topology(workflow_json, result.nodes)
    payload["created_at"] = row.get("created_at")
    payload["updated_at"] = row.get("updated_at")
    payload["name"] = row.get("workflow_name")
    payload["inputs"] = json.loads(row.get("inputs_json") or "{}")
    payload["interventions"] = result.interventions
    return payload


# ------------------------------------------------------------------ endpoints
@app.get("/health")
def health() -> Dict[str, Any]:
    provider = getattr(engine.provider, "name", "unknown")
    return {
        "status": "ok",
        "provider": provider,
        "auth": "token" if _required_token() else "disabled",
        "data_dir": str(engine.data_dir),
        "tables": engine.store.table_names(),
        "actions": engine.registry.names(),
        "templates": engine.template_ids(),
    }


@app.get("/api/templates")
def list_templates() -> Dict[str, Any]:
    return {"templates": engine.list_templates()}


@app.get("/api/templates/{template_id}")
def get_template(template_id: str) -> Dict[str, Any]:
    try:
        workflow = engine.load_template(template_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return {"template": workflow.to_dict()}


@app.post("/api/runs")
async def start_run(request: RunRequest) -> Dict[str, Any]:
    try:
        if request.workflow:
            workflow = load_workflow(request.workflow)
        elif request.workflow_yaml:
            # untrusted input: never probed against the server filesystem
            workflow = load_workflow(request.workflow_yaml, allow_path=False)
        elif request.workflow_id:
            try:
                workflow = engine.load_template(request.workflow_id)
            except KeyError as exc:
                raise HTTPException(
                    status_code=404, detail=f"unknown workflow template: {request.workflow_id}"
                ) from exc
        else:
            raise HTTPException(
                status_code=400, detail="workflow_id, workflow or workflow_yaml is required"
            )
    except HTTPException:
        raise
    except (ValueError, WorkflowValidationError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    try:
        injector = FaultInjector.from_config(request.faults or [])
    except (ValueError, TypeError) as exc:
        raise HTTPException(status_code=400, detail=f"invalid fault config: {exc}") from exc
    try:
        result = await engine.runner.start(workflow, request.inputs or {}, injector=injector)
    except DagValidationError as exc:
        raise HTTPException(status_code=422, detail={"message": str(exc), "issues": exc.issues}) from exc
    return {"run_id": result.run_id, "status": result.status.value, "run": _detail(result.run_id)}


@app.get("/api/runs")
def list_runs(limit: int = 30) -> Dict[str, Any]:
    rows = engine.store.list_runs(limit=limit)
    return {
        "runs": [
            {
                "run_id": row["run_id"],
                "workflow_id": row["workflow_id"],
                "name": row.get("workflow_name"),
                "status": row["status"],
                "created_at": row.get("created_at"),
                "updated_at": row.get("updated_at"),
                "error": row.get("error"),
            }
            for row in rows
        ]
    }


@app.get("/api/runs/{run_id}")
def get_run(run_id: str) -> Dict[str, Any]:
    return _detail(run_id)


@app.get("/api/runs/{run_id}/approvals")
def get_approvals(run_id: str) -> Dict[str, Any]:
    if engine.store.get_run(run_id) is None:
        raise HTTPException(status_code=404, detail=f"unknown run {run_id}")
    return {"approvals": [item.to_dict() for item in engine.runner.approvals.list(run_id)]}


@app.post("/api/runs/{run_id}/approvals/{approval_id}")
async def decide_approval(run_id: str, approval_id: str, request: DecisionRequest) -> Dict[str, Any]:
    try:
        await engine.runner.decide_approval(
            run_id,
            approval_id,
            request.decision,
            actor=request.actor,
            comment=request.comment,
        )
    except ApprovalNotFoundError as exc:
        # the approval does not exist or belongs to a different run
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ConcurrentApprovalError as exc:
        # somebody else decided the same approval first
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except InvalidRunStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    # any other failure is an internal error and must surface as 500
    return {"run": _detail(run_id)}


@app.post("/api/runs/{run_id}/resume")
async def resume_run(run_id: str) -> Dict[str, Any]:
    try:
        await engine.runner.resume(run_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except InvalidRunStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {"run": _detail(run_id)}


@app.get("/api/benchmark")
def benchmark() -> Dict[str, Any]:
    payload: Dict[str, Any] = {
        "available": False,
        "summary": None,
        "failures": [],
        "real_llm": None,
    }
    if BENCHMARK_SUMMARY.exists():
        try:
            summary = json.loads(BENCHMARK_SUMMARY.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            payload["error"] = str(exc)
        else:
            payload["available"] = True
            payload["summary"] = summary
            # the failing cases are reported as they are - never hidden
            payload["failures"] = summary.get("failures", [])
            payload["failure_count"] = len(payload["failures"])
    if REAL_BENCHMARK_SUMMARY.exists():
        try:
            payload["real_llm"] = json.loads(REAL_BENCHMARK_SUMMARY.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            payload["real_llm_error"] = str(exc)
    return payload


if UI_DIR.exists():
    app.mount("/ui", StaticFiles(directory=str(UI_DIR)), name="ui")


@app.get("/")
def index() -> Any:
    index_file = UI_DIR / "index.html"
    if not index_file.exists():
        return JSONResponse({"detail": "the console is not built"}, status_code=404)
    return FileResponse(str(index_file))
