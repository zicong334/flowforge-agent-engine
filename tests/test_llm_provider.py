"""LLM adapter behaviour: schema repair, hallucination guard, real HTTP provider."""
from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from actions.faults import FaultInjector
from engine.errors import LLMProviderError, SchemaValidationError
from llm.base import extract_json
from llm.mock import DeterministicMockProvider
from llm.openai_compat import OpenAICompatibleProvider

FENCE = chr(96) * 3


def test_extract_json_handles_fences_and_prose():
    assert extract_json('{"a": 1}') == {"a": 1}
    assert extract_json(FENCE + "json" + chr(10) + '{"a": 2}' + chr(10) + FENCE) == {"a": 2}
    assert extract_json('here you go: {"a": 3} thanks') == {"a": 3}


async def test_malformed_json_is_repaired():
    injector = FaultInjector.from_config([{"kind": "malformed_json", "target": "n1"}])
    provider = DeterministicMockProvider(injector=injector, latency_ms=0)
    result = await provider.complete(
        "prompt", role="planner", schema="planner_plan", context={"node_id": "n1"}
    )
    assert result.attempts == 2
    assert result.repaired is True
    assert result.value.goal


async def test_unfixable_schema_raises():
    injector = FaultInjector.from_config([{"kind": "invalid_schema", "target": "n1", "times": 9}])
    provider = DeterministicMockProvider(injector=injector, latency_ms=0)
    with pytest.raises(SchemaValidationError):
        await provider.complete(
            "prompt", role="planner", schema="planner_plan", context={"node_id": "n1"}
        )


async def test_hallucinated_action_is_detected_by_the_provider():
    injector = FaultInjector.from_config([{"kind": "hallucinated_action", "target": "w1"}])
    provider = DeterministicMockProvider(injector=injector, latency_ms=0)
    result = await provider.complete(
        "prompt",
        role="worker",
        schema="worker_action_spec",
        context={"node_id": "w1", "target_action": "create_change_ticket"},
    )
    assert result.value.action_name.startswith("unregistered_action_")


async def test_runner_repairs_a_hallucinated_action(engine):
    injector = FaultInjector.from_config([{"kind": "hallucinated_action", "target": "w1"}])
    workflow = {
        "id": "hallucination_case",
        "nodes": [
            {"id": "plan", "type": "planner_agent", "config": {"plan_steps": [
                {"id": "s1", "description": "预检", "target_action": "run_preflight_check"}]}},
            {"id": "w1", "type": "worker_agent", "requires": ["plan"], "config": {
                "target_action": "run_preflight_check", "params": {"service": "core-api"}}},
        ],
        "edges": [],
    }
    result = await engine.runner.start(workflow, {}, injector=injector)
    assert result.status.value == "SUCCEEDED"
    node = next(item for item in result.nodes if item["node_id"] == "w1")
    assert node["output"]["repaired"] is True
    assert node["output"]["action_name"] == "run_preflight_check"


class _StubHandler(BaseHTTPRequestHandler):
    calls = 0
    mode = "malformed_then_valid"

    def do_POST(self):  # noqa: N802 - stdlib naming
        _StubHandler.calls += 1
        length = int(self.headers.get("Content-Length", "0"))
        self.rfile.read(length)
        if _StubHandler.mode == "malformed_then_valid" and _StubHandler.calls == 1:
            content = "{this is not valid json"
        elif _StubHandler.mode == "error":
            body = json.dumps({"error": "boom"}).encode()
            self.send_response(500)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        else:
            content = json.dumps(
                {"action_name": "create_change_ticket", "params": {"title": "x"}, "rationale": "ok"}
            )
        body = json.dumps(
            {
                "model": "stub-model",
                "choices": [{"message": {"content": content}}],
                "usage": {"prompt_tokens": 11, "completion_tokens": 7, "total_tokens": 18},
            }
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):  # silence the default stderr logging
        return


@pytest.fixture()
def stub_server():
    _StubHandler.calls = 0
    _StubHandler.mode = "malformed_then_valid"
    server = HTTPServer(("127.0.0.1", 0), _StubHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}/v1"
    finally:
        server.shutdown()
        server.server_close()


async def test_openai_compatible_provider_repairs_over_http(stub_server):
    provider = OpenAICompatibleProvider(
        api_key="test-key", base_url=stub_server, model="stub-model", timeout=10
    )
    result = await provider.complete(
        "pick an action", role="worker", schema="worker_action_spec", context={"node_id": "w1"}
    )
    assert result.value.action_name == "create_change_ticket"
    assert result.attempts == 2
    assert result.repaired is True
    assert result.usage.total_tokens == 36
    await provider.aclose()


async def test_openai_compatible_provider_reports_http_errors(stub_server):
    _StubHandler.mode = "error"
    provider = OpenAICompatibleProvider(
        api_key="test-key", base_url=stub_server, model="stub-model", timeout=10
    )
    with pytest.raises(LLMProviderError):
        await provider.complete("hello", role="worker", schema="worker_action_spec")
    await provider.aclose()


async def test_provider_without_key_raises():
    provider = OpenAICompatibleProvider(api_key="", base_url="http://127.0.0.1:1/v1")
    with pytest.raises(LLMProviderError):
        await provider.generate("x", role="worker", schema="worker_action_spec")
