"""LLM adapter layer: one abstract interface, an offline mock and a real provider."""
from .base import LLMProvider, LLMResult, LLMRaw, LLMUsage
from .mock import DeterministicMockProvider
from .openai_compat import OpenAICompatibleProvider
from .schemas import SCHEMAS, CriticReview, PlannerPlan, WorkerActionSpec

__all__ = [
    "CriticReview",
    "DeterministicMockProvider",
    "LLMProvider",
    "LLMResult",
    "LLMRaw",
    "LLMUsage",
    "OpenAICompatibleProvider",
    "PlannerPlan",
    "SCHEMAS",
    "WorkerActionSpec",
    "build_provider",
]


def build_provider(kind: str = "auto", **kwargs):
    """Return an :class:`LLMProvider`.

    * ``kind="mock"``  -> always the deterministic offline provider
    * ``kind="real"``  -> the OpenAI-compatible HTTP provider
    * ``kind="auto"``  -> the real provider when ``FLOWFORGE_API_KEY`` is set,
                         otherwise the deterministic offline provider
    """
    kind = (kind or "auto").lower()
    if kind == "mock":
        return DeterministicMockProvider(**kwargs)
    if kind == "real":
        return OpenAICompatibleProvider(**kwargs)
    if kind == "auto":
        import os

        if os.getenv("FLOWFORGE_API_KEY"):
            return OpenAICompatibleProvider()
        return DeterministicMockProvider(**kwargs)
    raise ValueError(f"unknown provider kind: {kind}")
