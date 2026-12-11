"""Redis-backed LLM response cache with fail-open semantics."""
from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from typing import Any, Dict, Optional, Protocol

from llm.base import LLMProvider, LLMRaw, LLMResult, LLMUsage
from llm.schemas import schema_model


class CacheClientProtocol(Protocol):
    """Minimal synchronous Redis-compatible get/set protocol."""

    def get(self, key: str) -> Any: ...

    def set(self, key: str, value: str, ex: Optional[int] = None) -> Any: ...


class CachedProvider(LLMProvider):
    """Decorator wrapping an LLMProvider (including ChainedProvider) with Redis caching.

    - Key: sha256(provider, model, role, schema, prompt, temperature, context_digest)
    - Value: JSON-serialized LLMResult (for complete()) or LLMRaw (for generate())
    - Fail-open: any cache backend exception degrades transparently to inner provider calls.
    """

    def __init__(
        self,
        inner: LLMProvider,
        client: Optional[CacheClientProtocol] = None,
        *,
        ttl: int = 3600,
        prefix: str = "flowforge:llm:",
        backend_name: str = "redis",
    ) -> None:
        self.inner = inner
        self.client = client
        self.ttl = max(1, int(ttl))
        self.prefix = prefix
        self.backend_name = backend_name if client is not None else "disabled"
        self.name = getattr(inner, "name", "cached")
        self.max_schema_attempts = getattr(inner, "max_schema_attempts", 3)
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0
        self.errors = 0

    @property
    def injector(self) -> Any:  # type: ignore[override]
        return getattr(self.inner, "injector", None)

    @injector.setter
    def injector(self, value: Any) -> None:
        self.inner.injector = value

    @classmethod
    def from_env(cls, inner: LLMProvider) -> "CachedProvider":
        url = os.getenv("REDIS_URL", "").strip()
        ttl = int(os.getenv("FLOWFORGE_CACHE_TTL", "3600"))
        if not url:
            return cls(inner, client=None, ttl=ttl, backend_name="disabled")
        try:
            import redis

            client = redis.Redis.from_url(url, decode_responses=True, socket_timeout=1.5)
            return cls(inner, client=client, ttl=ttl, backend_name="redis")
        except Exception:
            return cls(inner, client=None, ttl=ttl, backend_name="disabled")

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "cache_hits": self.hits,
                "cache_misses": self.misses,
                "cache_errors": self.errors,
                "cache_backend": self.backend_name,
            }

    def _effective_model(self) -> str:
        model = getattr(self.inner, "model", None)
        if model:
            return str(model)
        primary = getattr(self.inner, "primary", None)
        if primary is not None and getattr(primary, "model", None):
            return str(primary.model)
        return str(getattr(self.inner, "name", "unknown"))

    def _effective_temperature(self) -> float:
        temp = getattr(self.inner, "temperature", None)
        if temp is not None:
            return float(temp)
        primary = getattr(self.inner, "primary", None)
        if primary is not None and getattr(primary, "temperature", None) is not None:
            return float(primary.temperature)
        return 0.0

    @staticmethod
    def _context_digest(context: Optional[Dict[str, Any]]) -> str:
        if not context:
            return ""
        clean = {k: v for k, v in context.items() if k != "injector"}
        if not clean:
            return ""
        return hashlib.sha256(
            json.dumps(clean, sort_keys=True, default=str, ensure_ascii=False).encode("utf-8")
        ).hexdigest()

    def build_key(
        self,
        prompt: str,
        *,
        role: str,
        schema: Optional[str],
        context: Optional[Dict[str, Any]] = None,
        kind: str = "complete",
    ) -> str:
        payload = {
            "kind": kind,
            "provider": getattr(self.inner, "name", "unknown"),
            "model": self._effective_model(),
            "role": role,
            "schema": schema or "",
            "prompt": prompt,
            "temperature": self._effective_temperature(),
            "context_digest": self._context_digest(context),
        }
        digest = hashlib.sha256(
            json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()
        return f"{self.prefix}{digest}"

    def _has_active_fault(self, context: Optional[Dict[str, Any]]) -> bool:
        inj = self._resolve_injector(context)
        if inj is None:
            return False
        faults = getattr(inj, "_faults", None) or getattr(inj, "faults", None)
        return bool(faults)

    def _get_cached(self, key: str) -> Optional[Dict[str, Any]]:
        if self.client is None:
            return None
        try:
            raw = self.client.get(key)
        except Exception:
            with self._lock:
                self.errors += 1
            return None
        if raw is None:
            return None
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        try:
            return json.loads(raw)
        except Exception:
            return None

    def _set_cached(self, key: str, payload: Dict[str, Any]) -> None:
        if self.client is None:
            return
        try:
            self.client.set(key, json.dumps(payload, ensure_ascii=False), ex=self.ttl)
        except Exception:
            with self._lock:
                self.errors += 1

    async def generate(
        self,
        prompt: str,
        *,
        role: str,
        schema: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> LLMRaw:
        if self.client is None or self._has_active_fault(context):
            return await self.inner.generate(prompt, role=role, schema=schema, context=context)

        key = self.build_key(prompt, role=role, schema=schema, context=context, kind="generate")
        cached = self._get_cached(key)
        if cached is not None:
            with self._lock:
                self.hits += 1
            u = cached.get("usage") or {}
            return LLMRaw(
                text=str(cached["text"]),
                usage=LLMUsage(
                    prompt_tokens=int(u.get("prompt_tokens", 0)),
                    completion_tokens=int(u.get("completion_tokens", 0)),
                    total_tokens=int(u.get("total_tokens", 0)),
                ),
                model=str(cached.get("model", "")),
            )

        with self._lock:
            self.misses += 1
        raw = await self.inner.generate(prompt, role=role, schema=schema, context=context)
        self._set_cached(
            key,
            {
                "text": raw.text,
                "model": raw.model,
                "usage": {
                    "prompt_tokens": raw.usage.prompt_tokens,
                    "completion_tokens": raw.usage.completion_tokens,
                    "total_tokens": raw.usage.total_tokens,
                },
            },
        )
        return raw

    async def repair(
        self,
        raw_text: str,
        error: str,
        *,
        role: str,
        schema: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> LLMRaw:
        return await self.inner.repair(raw_text, error, role=role, schema=schema, context=context)

    async def complete(
        self,
        prompt: str,
        *,
        role: str = "default",
        schema: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> LLMResult:
        if self.client is None or self._has_active_fault(context):
            return await self.inner.complete(prompt, role=role, schema=schema, context=context)

        key = self.build_key(prompt, role=role, schema=schema, context=context, kind="complete")
        cached = self._get_cached(key)
        if cached is not None:
            started = time.perf_counter()
            model_cls = schema_model(schema)
            value = model_cls.model_validate(cached["value"])
            u = cached.get("usage") or {}
            with self._lock:
                self.hits += 1
            return LLMResult(
                value=value,
                raw_text=str(cached["raw_text"]),
                attempts=int(cached.get("attempts", 1)),
                usage=LLMUsage(
                    prompt_tokens=int(u.get("prompt_tokens", 0)),
                    completion_tokens=int(u.get("completion_tokens", 0)),
                    total_tokens=int(u.get("total_tokens", 0)),
                ),
                latency_ms=(time.perf_counter() - started) * 1000.0,
                provider=str(cached.get("provider", self.name)),
                repaired=bool(cached.get("repaired", False)),
            )

        with self._lock:
            self.misses += 1
        result = await self.inner.complete(prompt, role=role, schema=schema, context=context)
        self._set_cached(
            key,
            {
                "value": result.value.model_dump(),
                "raw_text": result.raw_text,
                "attempts": result.attempts,
                "provider": result.provider,
                "repaired": result.repaired,
                "usage": {
                    "prompt_tokens": result.usage.prompt_tokens,
                    "completion_tokens": result.usage.completion_tokens,
                    "total_tokens": result.usage.total_tokens,
                },
            },
        )
        return result

    async def aclose(self) -> None:
        closer = getattr(self.inner, "aclose", None)
        if closer is not None:
            await closer()
