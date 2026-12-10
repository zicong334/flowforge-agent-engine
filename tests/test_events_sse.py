"""Async run mode + the SSE event feed.

The event hub is attached by the runner construction; the HTTP layer
replays the per-run buffer and follows it until the terminal status.
"""
from __future__ import annotations

import asyncio
import json
import os
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import httpx
import pytest

_DATA_DIR = Path(tempfile.mkdtemp(prefix="flowforge-sse-api-"))
os.environ.setdefault("FLOWFORGE_DATA_DIR", str(_DATA_DIR))
os.environ.setdefault("FLOWFORGE_PROVIDER", "mock")

from api.main import app  # noqa: E402
from engine.events import MAX_RETAINED_RUNS, EventHub  # noqa: E402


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
            "plan_steps": [
                {"id": "s1", "description": "预检", "target_action": "run_preflight_check"}
            ]
        },
    }


PLAIN_WORKFLOW = {
    "id": "sse_plain",
    "nodes": [
        _planner(),
        {
            "id": "ticket",
            "type": "action_node",
            "requires": ["plan"],
            "config": {"action": "create_change_ticket", "params": {"title": "sse"}},
        },
    ],
    "edges": [],
}

GATED_WORKFLOW = {
    "id": "sse_gated",
    "nodes": [
        _planner(),
        {
            "id": "release",
            "type": "action_node",
            "requires": ["plan"],
            "config": {"action": "trigger_release_webhook", "params": {"version": "v9"}},
        },
    ],
    "edges": [],
}


async def _read_events(client, run_id: str, out: List[Dict[str, Any]], done: asyncio.Event):
    """Consume the SSE stream of a run until the end marker."""
    async with client.stream("GET", f"/api/runs/{run_id}/events") as response:
        assert response.status_code == 200, await response.aread()
        assert response.headers["content-type"].startswith("text/event-stream")
        pending: Optional[str] = None
        async for raw in response.aiter_lines():
            line = raw.strip("\r")
            if line.startswith("event:"):
                pending = line.split(":", 1)[1].strip()
            elif line.startswith("data:"):
                payload = json.loads(line.split(":", 1)[1].strip())
                if pending == "end":
                    done.set()
                    return
                out.append(payload)
                pending = None
    done.set()


async def _wait_terminal(client, run_id: str, timeout: float = 15.0) -> Dict[str, Any]:
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        response = await client.get(f"/api/runs/{run_id}")
        if response.status_code == 200 and response.json()["status"] in (
            "SUCCEEDED", "FAILED", "ROLLED_BACK", "COMPENSATION_FAILED",
        ):
            return response.json()
        await asyncio.sleep(0.05)
    raise AssertionError(f"run {run_id} did not reach a terminal status in {timeout}s")


# ---------------------------------------------------------------- async mode
async def test_async_mode_accepts_202_and_completes(client):
    response = await client.post("/api/runs", json={"workflow": PLAIN_WORKFLOW, "mode": "async"})
    assert response.status_code == 202, response.text
    body = response.json()
    assert body["mode"] == "async" and body["run_id"]
    detail = await _wait_terminal(client, body["run_id"])
    assert detail["status"] == "SUCCEEDED"


async def test_async_mode_still_validates_before_accepting(client):
    broken = json.loads(json.dumps(PLAIN_WORKFLOW))
    broken["nodes"][1]["requires"] = ["ghost-node"]
    response = await client.post("/api/runs", json={"workflow": broken, "mode": "async"})
    assert response.status_code == 422, response.text


async def test_sync_mode_contract_is_unchanged(client):
    response = await client.post("/api/runs", json={"workflow": PLAIN_WORKFLOW})
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "SUCCEEDED"
    assert response.json()["run"]["run_id"]


async def test_bad_mode_is_a_422(client):
    response = await client.post("/api/runs", json={"workflow": PLAIN_WORKFLOW, "mode": "YOLO"})
    assert response.status_code == 422


# ---------------------------------------------------------------- SSE feed
async def test_sse_replays_full_history_of_a_finished_run(client):
    started = await client.post("/api/runs", json={"workflow": PLAIN_WORKFLOW})
    assert started.status_code == 200, started.text
    run_id = started.json()["run_id"]

    events: List[Dict[str, Any]] = []
    done = asyncio.Event()
    reader = asyncio.create_task(_read_events(client, run_id, events, done))
    await asyncio.wait_for(done.wait(), timeout=15)
    await reader

    kinds = [event["kind"] for event in events]
    assert "run" in kinds and "node" in kinds
    seqs = [event["seq"] for event in events]
    assert seqs == sorted(seqs), "sequence numbers must be monotonic"
    run_statuses = [event["status"] for event in events if event["kind"] == "run"]
    assert run_statuses[0] == "RUNNING"
    assert run_statuses[-1] == "SUCCEEDED"
    node_events = [e for e in events if e["kind"] == "node"]
    for node_id in ("plan", "ticket"):
        statuses = [e["status"] for e in node_events if e["node_id"] == node_id]
        assert "RUNNING" in statuses and "SUCCEEDED" in statuses


async def test_sse_404s_for_an_unknown_run(client):
    response = await client.get("/api/runs/not-a-real-run/events")
    assert response.status_code == 404, response.text


async def test_sse_follows_the_approval_gate_live(client):
    started = await client.post("/api/runs", json={"workflow": GATED_WORKFLOW, "mode": "async"})
    assert started.status_code == 202, started.text
    run_id = started.json()["run_id"]

    events: List[Dict[str, Any]] = []
    done = asyncio.Event()
    reader = asyncio.create_task(_read_events(client, run_id, events, done))

    # wait for the run to park on the gate, then approve it
    approval_id = None
    deadline = asyncio.get_event_loop().time() + 15
    while approval_id is None:
        if asyncio.get_event_loop().time() > deadline:
            raise AssertionError("the gated run never produced an approval")
        detail = await client.get(f"/api/runs/{run_id}")
        approvals = detail.json().get("approvals") or []
        if approvals and approvals[0]["status"] == "PENDING":
            approval_id = approvals[0]["approval_id"]
        else:
            await asyncio.sleep(0.05)

    decided = await client.post(
        f"/api/runs/{run_id}/approvals/{approval_id}", json={"decision": "APPROVED"}
    )
    assert decided.status_code == 200, decided.text
    await asyncio.wait_for(done.wait(), timeout=15)
    await reader

    approval_events = [e for e in events if e["kind"] == "approval"]
    assert any(e["status"] == "PENDING" for e in approval_events)
    assert any(e["status"] == "APPROVED" for e in approval_events)
    final = [e["status"] for e in events if e["kind"] == "run"][-1]
    assert final == "SUCCEEDED"


# ------------------------------------------------------------------- the hub
def test_hub_sequence_buffer_and_gap_detection():
    hub = EventHub()
    for i in range(600):
        hub.publish("r1", {"kind": "node", "i": i})
    events = hub.poll("r1", 0)
    assert len(events) == 512
    assert events[0]["seq"] == 600 - 512 + 1, "the consumer must see the gap, not a hole"
    assert [e["seq"] for e in events] == list(range(events[0]["seq"], 601))


def test_hub_lru_bounds_retained_runs():
    hub = EventHub()
    for i in range(MAX_RETAINED_RUNS + 50):
        hub.publish(f"run-{i}", {"kind": "run", "status": "RUNNING"})
    assert not hub.has("run-0"), "oldest runs are evicted first"
    assert hub.has(f"run-{MAX_RETAINED_RUNS + 49}")
