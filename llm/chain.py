"""Provider chaining: primary model first, fallback model on transport errors.

Mirrors the LLM_FALLBACK_* convention used by the surrounding tool chain:

    FLOWFORGE_API_KEY / FLOWFORGE_BASE_URL / FLOWFORGE_MODEL      (primary)
    LLM_FALLBACK_API_KEY / LLM_FALLBACK_BASE_URL / LLM_FALLBACK_MODEL  (fallback)

A fallback is only used for provider level failures (transport, HTTP error,
unparseable answer). Schema repair is handled inside the provider itself and
never triggers a fallback.
"""
from __future__ import annotations

import os
from typing import Any, Dict, Optional

from engine.errors import LLMProviderError

from .base import LLMProvider, LLMRaw
from .openai_compat import OpenAICompatibleProvider


class ChainedProvider(LLMProvider):
    """Try the primary provider, fall back to the secondary one."""

    name = "chained"

    def __init__(self, primary: LLMProvider, fallback: Optional[LLMProvider] = None) -> None:
        self.primary = primary
        self.fallback = fallback
        self.last_error: Optional[str] = None

    @classmethod
    def from_env(cls) -> "ChainedProvider":
        primary = OpenAICompatibleProvider()
        fallback = None
        if os.getenv("LLM_FALLBACK_API_KEY"):
            fallback = OpenAICompatibleProvider(
                api_key=os.getenv("LLM_FALLBACK_API_KEY"),
                base_url=os.getenv("LLM_FALLBACK_BASE_URL"),
                model=os.getenv("LLM_FALLBACK_MODEL"),
            )
        return cls(primary, fallback)

    async def generate(
        self,
        prompt: str,
        *,
        role: str,
        schema: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> LLMRaw:
        try:
            return await self.primary.generate(prompt, role=role, schema=schema, context=context)
        except LLMProviderError as exc:
            self.last_error = str(exc)
            if self.fallback is None:
                raise
            return await self.fallback.generate(prompt, role=role, schema=schema, context=context)

    async def aclose(self) -> None:
        for provider in (self.primary, self.fallback):
            closer = getattr(provider, "aclose", None)
            if closer is not None:
                await closer()
