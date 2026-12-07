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
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from actions.faults import FaultInjector
from engine.dsl import load_workflow
from engine.errors import DagValidationError, WorkflowValidationError
from engine.factory import build_engine
from engine.runner import RunResult

PROJECT_ROOT = Path(__file__).resolve().parent.parent
UI_DIR = PROJECT_ROOT / "ui"
DATA_DIR = Path(os.getenv("FLOWFORGE_DATA_DIR", str(PROJECT_ROOT / ".tmp" / "flowforge")))
PROVIDER_KIND = os.getenv("FLOWFORGE_PROVIDER", "auto")
BENCHMARK_SUMMARY = PROJECT_ROOT / "docs" / "evaluation" / "benchmark_summary.json"

engine = build_engine(DATA_DIR, provider_kind=PROVIDER_KIND)

app = FastAPI(
    title="FlowForge Agent Engine",
    version="0.1.0",
    description="Multi-agent DAG orchestration, reliable action execution, Saga compensation and human approval gates.",
)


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
            workflow = load_workflow(request.workflow_yaml)
        elif request.workflow_id:
            workflow = engine.load_template(request.workflow_id)
        else:
            raise HTTPException(status_code=400, detail="workflow_id, workflow or workflow_yaml is required")
    except HTTPException:
        raise
    except (ValueError, WorkflowValidationError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    injector = FaultInjector.from_config(request.faults or [])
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
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:  # concurrent double decision
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {"run": _detail(run_id)}


@app.post("/api/runs/{run_id}/resume")
async def resume_run(run_id: str) -> Dict[str, Any]:
    try:
        await engine.runner.resume(run_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return {"run": _detail(run_id)}


@app.get("/api/benchmark")
def benchmark() -> Dict[str, Any]:
    if not BENCHMARK_SUMMARY.exists():
        return {"available": False, "summary": None}
    try:
        summary = json.loads(BENCHMARK_SUMMARY.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return {"available": False, "summary": None, "error": str(exc)}
    summary.pop("failures", None)
    return {"available": True, "summary": summary}


if UI_DIR.exists():
    app.mount("/ui", StaticFiles(directory=str(UI_DIR)), name="ui")


@app.get("/")
def index() -> Any:
    index_file = UI_DIR / "index.html"
    if not index_file.exists():
        return JSONResponse({"detail": "the console is not built"}, status_code=404)
    return FileResponse(str(index_file))
