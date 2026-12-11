"""Composition root.

Wires the persistent store, the mock change-management backend, the action
registry and the orchestrator together. Both the FastAPI app, the CLI and the
benchmark harness build their engine through this factory.
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional

from actions.faults import FaultInjector
from actions.mock_service import MockDeployService
from actions.registry import ActionRegistry, build_default_registry
from engine.cache import CachedProvider
from engine.dsl import Workflow, load_workflow
from engine.runner import WorkflowRunner
from engine.store import Store
from llm.base import LLMProvider
from llm.chain import ChainedProvider
from llm.mock import DeterministicMockProvider
from llm.openai_compat import OpenAICompatibleProvider

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TEMPLATE_DIR = PROJECT_ROOT / "templates"
DEFAULT_DATA_DIR = PROJECT_ROOT / ".tmp" / "flowforge"


def build_provider(kind: str = "auto", **kwargs: Any) -> LLMProvider:
    """Pick the LLM backend: mock (offline) or the OpenAI-compatible client."""
    kind = (kind or "auto").lower()
    if kind == "mock":
        provider: LLMProvider = DeterministicMockProvider(**kwargs)
    elif kind == "real":
        candidate = OpenAICompatibleProvider()
        if not candidate.api_key:
            raise RuntimeError(
                "no API key found - set FLOWFORGE_API_KEY (or LLM_API_KEY / DEEPSEEK_API_KEY), "
                "or use the offline mock provider"
            )
        provider = candidate
    elif kind == "auto":
        candidate = OpenAICompatibleProvider()
        if candidate.api_key:
            if os.getenv("LLM_FALLBACK_API_KEY"):
                provider = ChainedProvider.from_env()
            else:
                provider = candidate
        else:
            provider = DeterministicMockProvider()
    else:
        raise ValueError(f"unknown provider kind: {kind}")

    if os.getenv("REDIS_URL", "").strip():
        return CachedProvider.from_env(provider)
    return provider


@dataclass
class WorkflowEngine:
    store: Store
    service: MockDeployService
    registry: ActionRegistry
    runner: WorkflowRunner
    provider: LLMProvider
    data_dir: Path
    template_dir: Path

    # ------------------------------------------------------------- templates
    def template_ids(self) -> List[str]:
        ids = []
        for path in sorted(self.template_dir.glob("*")):
            if path.suffix.lower() not in (".json", ".yaml", ".yml"):
                continue
            try:
                workflow = load_workflow(path)
            except Exception:  # noqa: BLE001 - a broken template must not break the API
                continue
            ids.append(workflow.id)
        return ids

    def load_template(self, template_id: str) -> Workflow:
        for path in sorted(self.template_dir.glob("*")):
            if path.suffix.lower() not in (".json", ".yaml", ".yml"):
                continue
            workflow = load_workflow(path)
            if workflow.id == template_id:
                return workflow
        raise KeyError(f"unknown workflow template: {template_id}")

    def list_templates(self) -> List[Dict[str, Any]]:
        items: List[Dict[str, Any]] = []
        for path in sorted(self.template_dir.glob("*")):
            if path.suffix.lower() not in (".json", ".yaml", ".yml"):
                continue
            try:
                workflow = load_workflow(path)
            except Exception:  # noqa: BLE001
                continue
            items.append(
                {
                    "id": workflow.id,
                    "name": workflow.name,
                    "description": workflow.description,
                    "version": workflow.version,
                    "node_count": len(workflow.nodes),
                    "format": path.suffix.lstrip("."),
                    "file": path.name,
                }
            )
        return items


def build_engine(
    data_dir: Optional[str] = None,
    provider_kind: str = "auto",
    injector: Optional[FaultInjector] = None,
) -> WorkflowEngine:
    """Build a ready to use engine instance."""
    root = Path(data_dir) if data_dir else DEFAULT_DATA_DIR
    root.mkdir(parents=True, exist_ok=True)
    store = Store(root / "engine.db")
    service = MockDeployService(root / "mock_backend.db")
    injector = injector if injector is not None else FaultInjector()
    registry = build_default_registry(service, injector)
    provider = build_provider(provider_kind)
    runner = WorkflowRunner(store, registry, provider)
    return WorkflowEngine(
        store=store,
        service=service,
        registry=registry,
        runner=runner,
        provider=provider,
        data_dir=root,
        template_dir=TEMPLATE_DIR,
    )
