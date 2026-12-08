"""OpenAI-compatible HTTP provider (works with OpenAI, DeepSeek, Qwen, vLLM...)."""
from __future__ import annotations

import asyncio
import json
import os
from typing import Any, Dict, Optional

import httpx

from engine.errors import LLMProviderError

from .base import LLMProvider, LLMRaw, LLMUsage


class OpenAICompatibleProvider(LLMProvider):
    """Calls any /chat/completions compatible endpoint.

    Configuration comes from FLOWFORGE_API_KEY / FLOWFORGE_BASE_URL /
    FLOWFORGE_MODEL (see .env.example).
    """

    name = "openai-compatible"

    def __init__(
        self,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        model: Optional[str] = None,
        timeout: Optional[float] = None,
        temperature: float = 0.0,
        max_tokens: int = 2048,
        client: Optional[httpx.AsyncClient] = None,
        json_mode: Optional[bool] = None,
        max_retries: int = 2,
        retry_base_delay: float = 0.5,
        send_metadata: Optional[bool] = None,
    ) -> None:
        self.api_key = (
            api_key
            if api_key is not None
            else (
                os.getenv("FLOWFORGE_API_KEY")
                or os.getenv("LLM_API_KEY")
                or os.getenv("DEEPSEEK_API_KEY")
                or ""
            )
        )
        self.base_url = (
            base_url
            or os.getenv("FLOWFORGE_BASE_URL")
            or os.getenv("LLM_BASE_URL")
            or "https://api.openai.com/v1"
        ).rstrip("/")
        self.model = (
            model
            or os.getenv("FLOWFORGE_MODEL")
            or os.getenv("LLM_MODEL")
            or "gpt-4o-mini"
        )
        self.timeout = float(timeout if timeout is not None else os.getenv("FLOWFORGE_TIMEOUT", "60"))
        self.temperature = float(temperature)
        self.max_tokens = int(max_tokens)
        default_json_mode = str(os.getenv("FLOWFORGE_JSON_MODE", "1")).lower() not in ("0", "false", "no")
        self.json_mode = default_json_mode if json_mode is None else json_mode
        # `metadata` is not part of the OpenAI chat/completions contract and several
        # gateways reject an unknown top level field, so it is opt-in only.
        default_send_metadata = str(os.getenv("FLOWFORGE_SEND_METADATA", "0")).lower() in (
            "1",
            "true",
            "yes",
        )
        self.send_metadata = default_send_metadata if send_metadata is None else bool(send_metadata)
        self.max_retries = max(0, int(max_retries))
        self.retry_base_delay = float(retry_base_delay)
        self._client = client
        self._owns_client = client is None

    @property
    def endpoint(self) -> str:
        return f"{self.base_url}/chat/completions"

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self.timeout)
        return self._client

    async def aclose(self) -> None:
        if self._owns_client and self._client is not None:
            await self._client.aclose()
            self._client = None

    def _backoff_delay(self, attempt: int, retry_after: Optional[str]) -> float:
        """Exponential backoff, honouring a numeric Retry-After header."""
        if retry_after:
            try:
                return max(0.0, min(float(retry_after), 30.0))
            except (TypeError, ValueError):
                pass
        return min(self.retry_base_delay * (2 ** max(0, attempt - 1)), 8.0)

    async def _post_with_retry(
        self, client: httpx.AsyncClient, headers: Dict[str, str], body: Dict[str, Any]
    ) -> httpx.Response:
        """POST with a light exponential backoff on 429 / 5xx / network timeouts.

        At most `max_retries` extra attempts are made. A 4xx other than 429 is a
        client side problem and fails immediately.
        """
        last_error: Optional[str] = None
        for attempt in range(1, self.max_retries + 2):
            try:
                response = await client.post(
                    self.endpoint, headers=headers, json=body, timeout=self.timeout
                )
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_error = f"provider request failed: {exc}"
                if attempt > self.max_retries:
                    raise LLMProviderError(last_error, provider=self.name) from exc
                await asyncio.sleep(self._backoff_delay(attempt, None))
                continue
            if response.status_code == 429 or response.status_code >= 500:
                if attempt > self.max_retries:
                    raise LLMProviderError(
                        f"provider returned HTTP {response.status_code}: {response.text[:300]}",
                        provider=self.name,
                        status_code=response.status_code,
                    )
                await asyncio.sleep(
                    self._backoff_delay(attempt, response.headers.get("Retry-After"))
                )
                continue
            return response
        # unreachable: the loop always returns or raises
        raise LLMProviderError(last_error or "provider request failed", provider=self.name)

    async def generate(
        self,
        prompt: str,
        *,
        role: str,
        schema: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> LLMRaw:
        if not self.api_key:
            raise LLMProviderError(
                "FLOWFORGE_API_KEY is not configured - use DeterministicMockProvider for offline runs",
                provider=self.name,
            )
        body: Dict[str, Any] = {
            "model": self.model,
            "temperature": self.temperature,
            "max_tokens": self.max_tokens,
            "messages": [
                {"role": "system", "content": self._system_prompt(role, schema)},
                {"role": "user", "content": prompt},
            ],
        }
        if self.json_mode:
            body["response_format"] = {"type": "json_object"}
        if context and self.send_metadata:
            body["metadata"] = {"flowforge_role": role}

        headers = {"Content-Type": "application/json", "Authorization": f"Bearer {self.api_key}"}
        client = self._get_client()
        response = await self._post_with_retry(client, headers, body)

        if response.status_code >= 400:
            raise LLMProviderError(
                f"provider returned HTTP {response.status_code}: {response.text[:300]}",
                provider=self.name,
                status_code=response.status_code,
            )
        try:
            payload = response.json()
        except (json.JSONDecodeError, ValueError) as exc:
            raise LLMProviderError("provider returned a non JSON response", provider=self.name) from exc

        try:
            text = payload["choices"][0]["message"]["content"]
        except (KeyError, IndexError, TypeError) as exc:
            raise LLMProviderError("provider response has no message content", provider=self.name) from exc
        if isinstance(text, list):
            text = "".join(part.get("text", "") for part in text if isinstance(part, dict))

        raw_usage = payload.get("usage") or {}
        usage = LLMUsage(
            prompt_tokens=int(raw_usage.get("prompt_tokens", 0) or 0),
            completion_tokens=int(raw_usage.get("completion_tokens", 0) or 0),
            total_tokens=int(raw_usage.get("total_tokens", 0) or 0),
        )
        return LLMRaw(text=text, usage=usage, model=str(payload.get("model") or self.model))

    def _system_prompt(self, role: str, schema: Optional[str]) -> str:
        base = (
            "You are a structured-output component of the FlowForge agent engine. "
            "Answer with a single valid JSON document and nothing else."
        )
        if schema:
            base += f" The document MUST satisfy the {schema} schema."
        return base
