"""Abstract LLM provider with strict schema validation and automatic repair."""
from __future__ import annotations

import hashlib
import json
import re
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Set

from pydantic import BaseModel, ValidationError

from engine.errors import LLMProviderError, SchemaValidationError
from .schemas import schema_model


@dataclass
class LLMUsage:
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0

    def add(self, other: "LLMUsage") -> None:
        self.prompt_tokens += other.prompt_tokens
        self.completion_tokens += other.completion_tokens
        self.total_tokens += other.total_tokens


@dataclass
class LLMRaw:
    """Raw provider output before schema validation."""

    text: str
    usage: LLMUsage = field(default_factory=LLMUsage)
    model: str = ""


@dataclass
class LLMResult:
    """A validated LLM answer plus the telemetry the engine reports."""

    value: BaseModel
    raw_text: str
    attempts: int = 1
    usage: LLMUsage = field(default_factory=LLMUsage)
    latency_ms: float = 0.0
    provider: str = ""
    repaired: bool = False


_FENCE_RE = re.compile(r"^\s*```(?:json)?\s*(.*?)\s*```\s*$", re.DOTALL)

# Fault kinds that corrupt the raw answer before validation. They live here, in
# the shared completion loop, so that *every* provider - including a real HTTP
# one - can be driven through the same "inject a fault, then let the model
# repair it" scenario.
_RAW_FAULT_KINDS: Set[str] = {"malformed_json", "missing_fields", "invalid_schema"}
# Fault kinds that corrupt the validated value (a schema valid answer that is
# still wrong, e.g. an action name that does not exist).
_VALUE_FAULT_KINDS: Set[str] = {"hallucinated_action"}


def _short_hash(*parts: Any) -> str:
    digest = hashlib.sha256("|".join(str(part) for part in parts).encode("utf-8")).hexdigest()
    return digest[:8]


def extract_json(text: str) -> Any:
    """Extract the JSON payload from an LLM answer (tolerates code fences)."""
    if text is None:
        raise ValueError("empty LLM response")
    candidate = text.strip()
    match = _FENCE_RE.match(candidate)
    if match:
        candidate = match.group(1).strip()
    try:
        return json.loads(candidate)
    except json.JSONDecodeError:
        pass
    start = candidate.find("{")
    if start == -1:
        start = candidate.find("[")
    if start == -1:
        raise ValueError(f"no JSON object found in LLM response: {candidate[:160]!r}")
    opener = candidate[start]
    closer = "}" if opener == "{" else "]"
    depth = 0
    in_string = False
    escape = False
    for index in range(start, len(candidate)):
        char = candidate[index]
        if in_string:
            if escape:
                escape = False
            elif char == "\\":
                escape = True
            elif char == chr(34):
                in_string = False
            continue
        if char == chr(34):
            in_string = True
        elif char == opener:
            depth += 1
        elif char == closer:
            depth -= 1
            if depth == 0:
                blob = candidate[start:index + 1]
                try:
                    return json.loads(blob)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"invalid JSON payload: {exc}") from exc
    raise ValueError("unterminated JSON payload in LLM response")


class LLMProvider(ABC):
    """Uniform interface implemented by every LLM backend."""

    name: str = "abstract"
    max_schema_attempts: int = 3
    # provider level fallback injector; the run scoped one in the context wins
    injector: Optional[Any] = None

    # ------------------------------------------------------------ fault hooks
    def _resolve_injector(self, context: Optional[Dict[str, Any]]) -> Any:
        """The run scoped injector wins over the provider level one."""
        return (context or {}).get("injector") or self.injector

    def apply_raw_fault(
        self,
        raw_text: str,
        *,
        role: str,
        schema: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> str:
        """Corrupt a raw answer according to a pending LLM fault.

        This is deliberately provider agnostic: a real model is asked for a
        valid answer and the fault is applied on top of it, so the repair round
        is still performed by the real backend.
        """
        injector = self._resolve_injector(context)
        if injector is None:
            return raw_text
        target = (context or {}).get("node_id") or "*"
        fault = injector.next_for(target, _RAW_FAULT_KINDS)
        if fault is None:
            return raw_text
        if fault.kind == "malformed_json":
            return '{"answer": "definitely not valid json'
        if fault.kind == "missing_fields":
            return json.dumps({"note": "the required schema fields are missing"})
        if fault.kind == "invalid_schema":
            # structurally wrong for every schema the engine uses, so it can
            # never be repaired no matter how many attempts are left
            return json.dumps({"definitely": "invalid", "score": "not-a-number"})
        return raw_text

    def apply_value_fault(
        self,
        value: BaseModel,
        *,
        role: str,
        schema: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> BaseModel:
        """Corrupt an already validated answer (hallucinated action name)."""
        injector = self._resolve_injector(context)
        if injector is None:
            return value
        target = (context or {}).get("node_id") or "*"
        fault = injector.next_for(target, _VALUE_FAULT_KINDS)
        if fault is None:
            return value
        if schema == "worker_action_spec" and hasattr(value, "action_name"):
            value.action_name = "unregistered_action_" + _short_hash(target, value.action_name)
        return value

    @abstractmethod
    async def generate(
        self,
        prompt: str,
        *,
        role: str,
        schema: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> LLMRaw:
        """Produce a raw text answer for the given prompt."""

    async def repair(
        self,
        raw_text: str,
        error: str,
        *,
        role: str,
        schema: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> LLMRaw:
        """Ask the backend to fix an invalid answer.

        The default implementation re-prompts the same backend with the
        validation error attached, which is what the OpenAI-compatible
        provider does.
        """
        repair_prompt = self.build_repair_prompt(
            raw_text, error, role=role, schema=schema, context=context
        )
        return await self.generate(repair_prompt, role=role, schema=schema, context=context)

    def build_repair_prompt(
        self,
        raw_text: str,
        error: str,
        *,
        role: str,
        schema: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> str:
        expected = ""
        if schema:
            try:
                expected = ", ".join(sorted(schema_model(schema).model_fields))
            except KeyError:
                expected = ""
        required = ""
        if schema:
            try:
                model = schema_model(schema)
                required = ", ".join(
                    sorted(
                        name
                        for name, field in model.model_fields.items()
                        if field.is_required()
                    )
                )
            except KeyError:
                required = ""
        lines = [
            "Your previous answer was rejected by the JSON schema validator.",
            f"Validation error: {error}",
        ]
        if expected:
            lines.append(f"The JSON object must contain these top level fields: {expected}.")
        if required:
            lines.append(f"These fields are mandatory: {required}.")
        allowed = (context or {}).get("allowed_actions") or []
        if allowed:
            lines.append(
                "The action_name MUST be one of: " + ", ".join(str(item) for item in allowed) + "."
            )
        target = (context or {}).get("target_action")
        if target:
            lines.append(f"The expected action for this node is {target}.")
        lines.append(
            "Return ONLY a corrected JSON document that satisfies the schema - "
            "no wrapper object, no prose, no markdown fences."
        )
        lines.append(f"Previous answer: {raw_text[:800]}")
        return "\n".join(lines)

    async def complete(
        self,
        prompt: str,
        *,
        role: str = "default",
        schema: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> LLMResult:
        """Generate, validate and (if needed) repair an answer.

        Raises :class:`SchemaValidationError` when the answer cannot be
        repaired within `max_schema_attempts` attempts.
        """
        context = dict(context or {})
        model = schema_model(schema)
        usage = LLMUsage()
        started = time.perf_counter()
        last_error = "unknown error"
        attempts = 0
        repaired = False
        raw: Optional[LLMRaw] = None

        # The budget counts *LLM calls*, not validation rounds: the first call is
        # generate(), every later call is repair() on the previous raw answer.
        # This keeps the total number of backend calls <= max_schema_attempts and
        # makes `attempts` an honest telemetry value.
        budget = max(1, int(self.max_schema_attempts))
        while attempts < budget:
            attempts += 1
            if raw is None:
                raw = await self.generate(prompt, role=role, schema=schema, context=context)
            else:
                raw = await self.repair(
                    raw.text, last_error, role=role, schema=schema, context=context
                )
                repaired = True
            usage.add(raw.usage)
            # the fault is applied to whatever the backend answered, so the
            # injection works identically for the mock and for a real model
            text = self.apply_raw_fault(raw.text, role=role, schema=schema, context=context)
            try:
                value = self.validate(text, model, role=role, schema=schema)
            except (ValueError, SchemaValidationError) as exc:
                last_error = str(exc)
                raw = LLMRaw(text=text, usage=raw.usage, model=raw.model)
                continue
            value = self.apply_value_fault(value, role=role, schema=schema, context=context)
            return LLMResult(
                value=value,
                raw_text=text,
                attempts=attempts,
                usage=usage,
                latency_ms=(time.perf_counter() - started) * 1000.0,
                provider=self.name,
                repaired=repaired,
            )

        raise SchemaValidationError(
            f"{role} produced an invalid answer after {attempts} attempt(s): {last_error}",
            role=role,
            schema=schema,
            attempts=attempts,
            last_error=last_error,
        )

    def validate(
        self,
        text: str,
        model: type[BaseModel],
        *,
        role: str = "default",
        schema: Optional[str] = None,
    ) -> BaseModel:
        """Parse + validate a raw answer against the Pydantic model."""
        try:
            payload = extract_json(text)
        except ValueError as exc:
            raise SchemaValidationError(str(exc), role=role, schema=schema) from exc
        if not isinstance(payload, dict):
            raise SchemaValidationError(
                f"expected a JSON object, got {type(payload).__name__}", role=role, schema=schema
            )
        errors = []
        for candidate in self._candidate_payloads(payload, schema):
            try:
                return model.model_validate(candidate)
            except ValidationError as exc:
                errors.append(exc)
        first = errors[0]
        raise SchemaValidationError(
            f"schema validation failed: {first.error_count()} error(s): {first}", role=role, schema=schema
        )

    @staticmethod
    def _candidate_payloads(payload: dict, schema: Optional[str]) -> list:
        """Return the payload plus the wrapper shapes a model may have used."""
        candidates: list = []

        def add(item: Any) -> None:
            if isinstance(item, dict) and item not in candidates:
                candidates.append(item)

        add(payload)
        if len(payload) == 1:
            only = next(iter(payload.values()))
            if isinstance(only, dict):
                add(only)
        for key in (
            "plan",
            "review",
            "result",
            "output",
            "data",
            "response",
            "spec",
            "action",
            "answer",
            "payload",
            "content",
            "json",
        ):
            if key in payload and isinstance(payload[key], dict):
                add(payload[key])
        if schema and isinstance(payload.get(schema), dict):
            add(payload[schema])
        return candidates
