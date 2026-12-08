"""Red team tests for the HTTP surface.

The API must map failures to the right status code and must never hide the
failing benchmark cases behind a clean looking payload.
"""
from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

import httpx
import pytest

# api.main builds its engine at import time, so the data directory has to be
# redirected before the module is imported.
_DATA_DIR = Path(tempfile.mkdtemp(prefix="flowforge-redteam-api-"))
os.environ["FLOWFORGE_DATA_DIR"] = str(_DATA_DIR)
os.environ["FLOWFORGE_PROVIDER"] = "mock"

import api.main as api_main  # noqa: E402
from api.main import app, lifespan, release_resources  # noqa: E402


@pytest.fixture()
async def client():
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as handle:
        yield handle


def _planner(nid="plan"):
    return {
        "id": nid,
        "type": "planner_agent",
        "requires": [],
        "config": {
            "plan_steps": [{"id": "s1", "description": "预检", "target_action": "run_preflight_check"}]
        },
    }


def _action(nid, act, params=None, requires=None, **extra):
    config = {"action": act, "params": params or {}}
    config.update(extra)
    return {"id": nid, "type": "action_node", "requires": requires or [], "config": config}


GATED_WORKFLOW = {
    "id": "redteam_gated",
    "nodes": [_planner(), _action("release", "trigger_release_webhook", {"version": "v2"}, requires=["plan"])],
    "edges": [],
}

PLAIN_WORKFLOW = {
    "id": "redteam_plain",
    "nodes": [_planner(), _action("t", "create_change_ticket", {"title": "x"}, requires=["plan"])],
    "edges": [],
}

IRREVERSIBLE_WORKFLOW = {
    "id": "redteam_irreversible",
    "nodes": [
        _planner(),
        _action("create_ticket", "create_change_ticket", {"title": "x"}, requires=["plan"]),
        _action("notify", "send_oncall_alert", {"message": "m"}, requires=["create_ticket"]),
        _action(
            "release",
            "trigger_release_webhook",
            {"version": "v2"},
            requires=["notify"],
            approval_required=False,
        ),
    ],
    "edges": [],
}


# --------------------------------------------------------------- status codes
async def test_an_unknown_template_returns_404(client):
    response = await client.post("/api/runs", json={"workflow_id": "does_not_exist"})
    assert response.status_code == 404, response.text
    assert "does_not_exist" in response.json()["detail"]


async def test_a_missing_workflow_reference_returns_400(client):
    response = await client.post("/api/runs", json={})
    assert response.status_code == 400, response.text


async def test_approvals_of_an_unknown_run_return_404(client):
    response = await client.get("/api/runs/no-such-run/approvals")
    assert response.status_code == 404, response.text


async def test_an_approval_of_another_run_returns_404(client):
    gated = await client.post("/api/runs", json={"workflow": GATED_WORKFLOW})
    assert gated.status_code == 200, gated.text
    gated_run = gated.json()["run"]
    approval_id = gated_run["approvals"][0]["approval_id"]

    plain = await client.post("/api/runs", json={"workflow": PLAIN_WORKFLOW})
    assert plain.status_code == 200, plain.text
    plain_run = plain.json()["run"]

    response = await client.post(
        f"/api/runs/{plain_run['run_id']}/approvals/{approval_id}",
        json={"decision": "APPROVED"},
    )
    assert response.status_code == 404, (
        "an approval must never be usable to drive a different run"
    )


async def test_an_internal_error_is_not_masked_as_a_conflict(client, monkeypatch):
    gated = await client.post("/api/runs", json={"workflow": GATED_WORKFLOW})
    gated_run = gated.json()["run"]
    approval_id = gated_run["approvals"][0]["approval_id"]

    async def _boom(*args, **kwargs):
        raise RuntimeError("the database is on fire")

    monkeypatch.setattr(api_main.engine.runner, "decide_approval", _boom)
    response = await client.post(
        f"/api/runs/{gated_run['run_id']}/approvals/{approval_id}",
        json={"decision": "APPROVED"},
    )
    assert response.status_code == 500, (
        f"an internal failure must surface as 500, got {response.status_code}"
    )


async def test_resuming_a_terminal_run_returns_409(client):
    started = await client.post("/api/runs", json={"workflow": PLAIN_WORKFLOW})
    run_id = started.json()["run"]["run_id"]
    assert started.json()["run"]["status"] == "SUCCEEDED"

    response = await client.post(f"/api/runs/{run_id}/resume")
    assert response.status_code == 409, response.text


async def test_resuming_an_unknown_run_returns_404(client):
    response = await client.post("/api/runs/no-such-run/resume")
    assert response.status_code == 404, response.text


# ----------------------------------------------------- persisted interventions
async def test_the_run_detail_returns_the_persisted_interventions(client):
    started = await client.post(
        "/api/runs",
        json={
            "workflow": IRREVERSIBLE_WORKFLOW,
            "faults": [{"kind": "business_error", "target": "release", "times": 1}],
        },
    )
    assert started.status_code == 200, started.text
    run_id = started.json()["run"]["run_id"]

    detail = await client.get(f"/api/runs/{run_id}")
    assert detail.status_code == 200
    payload = detail.json()
    assert payload["status"] == "COMPENSATION_FAILED"
    assert payload["interventions"], (
        "the manual intervention list must be returned by a fresh GET"
    )
    assert payload["interventions"][0]["action"] == "send_oncall_alert"


# --------------------------------------------------------- benchmark payload
async def test_the_benchmark_endpoint_never_hides_the_failing_cases(client, tmp_path, monkeypatch):
    fake = tmp_path / "summary.json"
    fake.write_text(
        json.dumps(
            {
                "total": 3,
                "end_to_end_pass_rate": 0.6667,
                "failures": [{"case_id": "S9-001", "failures": ["boom"]}],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(api_main, "BENCHMARK_SUMMARY", fake)

    payload = (await client.get("/api/benchmark")).json()
    assert payload["available"] is True
    assert payload["failure_count"] == 1
    assert payload["failures"][0]["case_id"] == "S9-001", (
        "the failing cases must be exposed, not dropped from the response"
    )


# ------------------------------------------------------------- shutdown hooks
class _SpyProvider:
    def __init__(self):
        self.closed = False

    async def aclose(self):
        self.closed = True


class _SpyCloseable:
    def __init__(self, explode=False):
        self.closed = False
        self.explode = explode

    def close(self):
        self.closed = True
        if self.explode:
            raise RuntimeError("close failed")


class _SpyEngine:
    def __init__(self, explode=False):
        self.provider = _SpyProvider()
        self.store = _SpyCloseable()
        self.service = _SpyCloseable(explode=explode)


async def test_release_resources_closes_the_provider_and_both_handles():
    spy = _SpyEngine()
    await release_resources(spy)
    assert spy.provider.closed is True
    assert spy.store.closed is True
    assert spy.service.closed is True


async def test_a_failing_close_never_breaks_the_shutdown():
    spy = _SpyEngine(explode=True)
    await release_resources(spy)
    assert spy.store.closed is True, "a failing close must not stop the other handles"


def test_the_app_wires_the_lifespan():
    assert app.router.lifespan_context is lifespan
