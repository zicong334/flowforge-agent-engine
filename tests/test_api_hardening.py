"""Hardening tests for the HTTP surface.

Covers the three P0 fixes: the workflow_yaml input must never be probed
against the server filesystem, malformed fault configs must map to 400 (not
500), and FLOWFORGE_SERVICE_TOKEN gates every POST under /api/.
"""
from __future__ import annotations

import os
import tempfile
from pathlib import Path

import httpx
import pytest

_DATA_DIR = Path(tempfile.mkdtemp(prefix="flowforge-hardening-api-"))
os.environ.setdefault("FLOWFORGE_DATA_DIR", str(_DATA_DIR))
os.environ.setdefault("FLOWFORGE_PROVIDER", "mock")

from api.main import app  # noqa: E402
from engine.dsl import load_workflow  # noqa: E402


@pytest.fixture()
async def client():
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as handle:
        yield handle


def _workflow():
    return {
        "id": "hardening_wf",
        "nodes": [
            {
                "id": "plan",
                "type": "planner_agent",
                "requires": [],
                "config": {
                    "plan_steps": [
                        {"id": "s1", "description": "预检", "target_action": "run_preflight_check"}
                    ]
                },
            }
        ],
        "edges": [],
    }


# ------------------------------------------------------ filesystem probe seal
async def test_workflow_yaml_is_never_treated_as_a_server_path(client):
    """A string naming a file that exists on disk must not be read or probed."""
    existing = str(Path("requirements.txt").resolve())
    assert os.path.isfile(existing), "the fixture relies on a real local path"
    response = await client.post("/api/runs", json={"workflow_yaml": existing})
    assert response.status_code == 400, response.text
    detail = response.json()["detail"]
    assert "requirements.txt" not in detail, (
        "the error must not echo the probed path or its parse context"
    )


def test_load_workflow_rejects_path_objects_when_disabled():
    with pytest.raises(ValueError, match="not accepted"):
        load_workflow(Path("requirements.txt"), allow_path=False)


def test_load_workflow_still_loads_files_for_trusted_callers(tmp_path):
    wf = tmp_path / "wf.json"
    wf.write_text('{"id": "ok", "nodes": [], "edges": []}', encoding="utf-8")
    assert load_workflow(str(wf)).id == "ok"


# ------------------------------------------------------- malformed fault config
async def test_unknown_fault_kind_returns_400_not_500(client):
    response = await client.post(
        "/api/runs",
        json={"workflow": _workflow(), "faults": [{"kind": "totally_unknown_kind"}]},
    )
    assert response.status_code == 400, response.text
    assert "invalid fault config" in response.json()["detail"]


async def test_non_mapping_fault_returns_400(client):
    response = await client.post(
        "/api/runs", json={"workflow": _workflow(), "faults": [123]}
    )
    assert response.status_code in (400, 422), response.text


# --------------------------------------------------------------- service token
async def test_token_disabled_mode_is_the_default(client, monkeypatch):
    monkeypatch.delenv("FLOWFORGE_SERVICE_TOKEN", raising=False)
    response = await client.post("/api/runs", json={"workflow": _workflow()})
    assert response.status_code == 200, response.text
    health = await client.get("/health")
    assert health.json()["auth"] == "disabled"


async def test_token_gate_requires_the_header(client, monkeypatch):
    monkeypatch.setenv("FLOWFORGE_SERVICE_TOKEN", "s3cret-token")
    body = {"workflow": _workflow()}

    unauthed = await client.post("/api/runs", json=body)
    assert unauthed.status_code == 401, unauthed.text
    assert unauthed.json()["detail"] == "invalid or missing service token"

    wrong = await client.post(
        "/api/runs", json=body, headers={"X-FlowForge-Token": "wrong"}
    )
    assert wrong.status_code == 401, wrong.text

    right = await client.post(
        "/api/runs", json=body, headers={"X-FlowForge-Token": "s3cret-token"}
    )
    assert right.status_code == 200, right.text

    # reads stay public so the monitoring console keeps working
    listed = await client.get("/api/runs")
    assert listed.status_code == 200, listed.text
    health = await client.get("/health")
    assert health.json()["auth"] == "token"
