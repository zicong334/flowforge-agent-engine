"""Offline, fully deterministic LLM provider.

The provider is the default backend of the engine: it needs no API key, it
never touches the network, and it produces byte-identical answers for the
same inputs, which is what makes the 120+ benchmark cases reproducible.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
from typing import Any, Dict, List, Optional

from actions.faults import FaultInjector

from .base import LLMProvider, LLMRaw, LLMUsage
from .schemas import CriticReview, PlannerPlan, PlannedStep, WorkerActionSpec


def _deterministic_score(prompt: str, context: Dict[str, Any]) -> float:
    digest = hashlib.sha256(
        (prompt + json.dumps(context, sort_keys=True, default=str)).encode("utf-8")
    ).hexdigest()
    return round(0.5 + (int(digest[:8], 16) % 50) / 100.0, 2)


class DeterministicMockProvider(LLMProvider):
    """Deterministic offline provider with controllable fault injection."""

    name = "deterministic-mock"

    def __init__(
        self,
        injector: Optional[FaultInjector] = None,
        latency_ms: float = 1.0,
        token_base: int = 120,
        max_schema_attempts: int = 3,
    ) -> None:
        self.injector = injector if injector is not None else FaultInjector()
        self.latency_ms = float(latency_ms)
        self.token_base = int(token_base)
        self.max_schema_attempts = max_schema_attempts

    async def generate(
        self,
        prompt: str,
        *,
        role: str,
        schema: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> LLMRaw:
        context = dict(context or {})
        if self.latency_ms > 0:
            await asyncio.sleep(self.latency_ms / 1000.0)

        # LLM level fault injection is applied by LLMProvider.complete(), not here,
        # so the mock and a real backend behave identically.
        payload = self._build(role, context)
        text = json.dumps(payload, ensure_ascii=False)
        return LLMRaw(text=text, usage=self._usage(prompt, text), model="deterministic-mock")

    async def repair(
        self,
        raw_text: str,
        error: str,
        *,
        role: str,
        schema: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> LLMRaw:
        """Rebuild a schema-valid answer from the same context."""
        context = dict(context or {})
        payload = self._build(role, context)
        text = json.dumps(payload, ensure_ascii=False)
        return LLMRaw(text=text, usage=self._usage("", text), model="deterministic-mock")

    # ------------------------------------------------------------------ helpers
    def _usage(self, prompt: str, text: str) -> LLMUsage:
        prompt_tokens = max(1, len(prompt) // 4) if prompt else 0
        completion_tokens = max(1, len(text) // 4) if text else 0
        return LLMUsage(
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            total_tokens=prompt_tokens + completion_tokens + self.token_base // 10,
        )

    def _build(self, role: str, context: Dict[str, Any]) -> Dict[str, Any]:
        if role == "planner":
            return self._build_plan(context).model_dump()
        if role == "worker":
            return self._build_worker(context).model_dump()
        if role == "critic":
            return self._build_critic(context).model_dump()
        payload = context.get("payload")
        if isinstance(payload, dict):
            return payload
        return {"ok": True, "role": role}

    def _build_plan(self, context: Dict[str, Any]) -> PlannerPlan:
        raw_steps = context.get("plan_steps") or []
        steps: List[PlannedStep] = []
        for index, item in enumerate(raw_steps, start=1):
            if isinstance(item, PlannedStep):
                steps.append(item)
            elif isinstance(item, dict):
                steps.append(
                    PlannedStep(
                        id=str(item.get("id") or f"step-{index}"),
                        description=str(item.get("description") or "execute step"),
                        target_action=item.get("target_action"),
                        expected_outputs=list(item.get("expected_outputs") or []),
                    )
                )
            else:
                steps.append(PlannedStep(id=f"step-{index}", description=str(item)))
        if not steps:
            steps = [PlannedStep(id="step-1", description="execute the requested workflow node sequence")]
        return PlannerPlan(
            goal=str(context.get("goal") or "complete the requested change workflow"),
            steps=steps,
            risk_level=context.get("risk_level", "low"),
            notes=str(context.get("notes") or ""),
        )

    def _build_worker(self, context: Dict[str, Any]) -> WorkerActionSpec:
        allowed: List[str] = list(context.get("allowed_actions") or [])
        target = context.get("target_action") or (allowed[0] if allowed else "no_op")
        return WorkerActionSpec(
            action_name=str(target),
            params=dict(context.get("params") or {}),
            rationale=str(context.get("rationale") or "derived from the planner output"),
            preconditions=list(context.get("preconditions") or []),
        )

    def _build_critic(self, context: Dict[str, Any]) -> CriticReview:
        score = context.get("score")
        if score is None:
            score = _deterministic_score(str(context.get("prompt", "")), context)
        approved = context.get("approved")
        if approved is None:
            approved = float(score) >= 0.7
        risks = context.get("risks")
        if risks is None:
            risks = [] if approved else ["preflight evidence incomplete"]
        return CriticReview(
            score=float(score),
            approved=bool(approved),
            risks=[str(item) for item in risks],
            reasoning=str(context.get("reasoning") or f"automated review, score={score}"),
            required_followups=[str(item) for item in (context.get("required_followups") or [])],
        )
