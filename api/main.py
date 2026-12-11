"""FastAPI backend for the FlowForge agent engine.

Endpoints
---------
GET  /health                             liveness + engine capabilities
GET  /api/templates                      the three built-in workflow templates
GET  /api/templates/{template_id}        one template as a DSL document
POST /api/runs                           start a run (template id or custom DSL)
GET  /api/runs                           recent runs
GET  /api/runs/{run_id}                  run detail: nodes, timings, ledger, saga stack
GET  /api/runs/{run_id}/events           SSE feed: run / node / approval state changes
GET  /api/runs/{run_id}/approvals        the approval records of a run
POST /api/runs/{run_id}/approvals/{id}   approve or reject a gate
POST /api/runs/{run_id}/resume           resume a paused / interrupted run
GET  /api/benchmark                      the latest benchmark summary
GET  /                                   the single page monitoring console

POST /api/runs accepts "mode": "async" - it then validates the DAG,
accepts with 202 + run_id and drives the run as a background task; the
client follows progress on the SSE endpoint instead of holding the
request open. Sync mode (the default) keeps the old blocking contract.

Security: when FLOWFORGE_SERVICE_TOKEN is set, every POST under /api/ must
carry the matching X-FlowForge-Token header (401 otherwise). With the
variable unset the service runs in dev mode without auth.
"""
from __future__ import annotations

import asyncio
import hmac
import json
import os
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Optional, Set

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, field_validator

from actions.faults import FaultInjector
from engine.dag import validate_workflow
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
from engine.state import TERMINAL_RUN_STATUSES, RunStatus

TERMINAL_VALUES = {status.value for status in TERMINAL_RUN_STATUSES}
BACKGROUND_TASKS: Set["asyncio.Task[Any]"] = set()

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
    mode: str = Field(
        default="sync",
        description="sync waits for the run to settle; async returns 202 with the "
        "run_id and the work continues in the background (watch it via /events SSE)",
    )

    @field_validator("mode")
    @classmethod
    def _validate_mode(cls, value: str) -> str:
        lowered = str(value).lower()
        if lowered not in ("sync", "async"):
            raise ValueError("mode must be 'sync' or 'async'")
        return lowered


class DecisionRequest(BaseModel):
    decision: str = Field(default="APPROVED", description="APPROVED or REJECTED")
    actor: str = Field(default="operator")
    comment: str = Field(default="")


# -------------------------------------------------------------------- helpers
def _spawn(coro: Any, *, what: str) -> "asyncio.Task[Any]":
    """Fire-and-forget with a strong reference and a loud failure log."""
    task = asyncio.create_task(coro)
    BACKGROUND_TASKS.add(task)

    def _done(finished: "asyncio.Task[Any]") -> None:
        BACKGROUND_TASKS.discard(finished)
        if not finished.cancelled():
            error = finished.exception()
            if error is not None:
                print(f"[api] background {what} failed: {type(error).__name__}: {error}", flush=True)

    task.add_done_callback(_done)
    return task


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
    cache_stats = (
        engine.provider.stats()
        if hasattr(engine.provider, "stats")
        else {"cache_hits": 0, "cache_misses": 0, "cache_backend": "disabled"}
    )
    return {
        "status": "ok",
        "provider": provider,
        "auth": "token" if _required_token() else "disabled",
        "data_dir": str(engine.data_dir),
        "tables": engine.store.table_names(),
        "actions": engine.registry.names(),
        "templates": engine.template_ids(),
        "cache_hits": cache_stats.get("cache_hits", 0),
        "cache_misses": cache_stats.get("cache_misses", 0),
        "cache_backend": cache_stats.get("cache_backend", "disabled"),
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

    if request.mode == "async":
        # validate before accepting: a 202 must mean the run row will exist
        try:
            validate_workflow(workflow, engine.registry)
        except DagValidationError as exc:
            raise HTTPException(
                status_code=422, detail={"message": str(exc), "issues": exc.issues}
            ) from exc
        run_id = uuid.uuid4().hex
        _spawn(
            engine.runner.start(
                workflow, request.inputs or {}, run_id=run_id, injector=injector
            ),
            what=f"run {run_id}",
        )
        return JSONResponse(
            status_code=202,
            content={"run_id": run_id, "status": RunStatus.RUNNING.value, "mode": "async"},
        )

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


@app.get("/api/runs/{run_id}/events")
async def run_events(run_id: str) -> Any:
    """SSE feed of run / node / approval state changes.

    Replays the hub's bounded per-run buffer from seq 0, then follows until
    the run reaches a terminal status. Runs older than the buffer (or started
    before a restart) fall back to a database snapshot poll, so the stream is
    complete from the caller's point of view either way.
    """
    hub = engine.runner.events
    for _ in range(20):  # grace for the async-accepted run whose row is a tick old
        if engine.store.get_run(run_id) is not None or hub.has(run_id):
            break
        await asyncio.sleep(0.1)
    else:
        raise HTTPException(status_code=404, detail=f"unknown run {run_id}")

    async def stream() -> AsyncIterator[str]:
        cursor = 0
        tick = 0
        last_snapshot: Optional[str] = None
        while True:
            for event in hub.poll(run_id, cursor):
                cursor = int(event["seq"])
                yield f"data: {json.dumps(event, ensure_ascii=False, default=str)}\n\n"
            row = engine.store.get_run(run_id)
            if not hub.poll(run_id, cursor) and row is not None and not hub.has(run_id):
                # pre-buffer history (server restart): synthesise a snapshot event
                snapshot = json.dumps(
                    {"kind": "snapshot", "run_id": run_id, "status": row["status"]},
                    ensure_ascii=False,
                )
                if snapshot != last_snapshot:
                    last_snapshot = snapshot
                    yield f"data: {snapshot}\n\n"
            if row is not None and row["status"] in TERMINAL_VALUES:
                if not hub.poll(run_id, cursor):
                    yield "event: end\ndata: {\"status\": \"%s\"}\n\n" % row["status"]
                    return
            if tick and tick % 100 == 0:
                yield ": ping\n\n"  # keep proxies from buffering a quiet stream
            tick += 1
            await asyncio.sleep(0.1)

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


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
