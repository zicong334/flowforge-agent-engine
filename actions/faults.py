"""Deterministic fault injection used by the evaluation suite and the demos.

Supported fault kinds:

Action side
    timeout              - simulated network timeout (retryable)
    http_429             - simulated rate limiting (retryable)
    http_500             - simulated server error (retryable)
    business_error       - unrecoverable business violation (never retried)
    invalid_params       - invalid parameters (never retried)
    auth_error           - authentication failure (never retried)
    compensation_failure - the compensation action itself fails

LLM side
    malformed_json       - the provider returns broken JSON
    hallucinated_action  - the provider invents an action name
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Set

FAULT_KINDS: Set[str] = {
    "timeout",
    "http_429",
    "http_500",
    "business_error",
    "invalid_params",
    "auth_error",
    "compensation_failure",
    "malformed_json",
    "hallucinated_action",
    "invalid_schema",
    "missing_fields",
}


@dataclass
class FaultSpec:
    """A single injected fault."""

    kind: str
    times: int = 1
    target: Optional[str] = None
    message: str = ""
    payload: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "kind": self.kind,
            "times": self.times,
            "target": self.target,
            "message": self.message,
            "payload": self.payload,
        }


class FaultInjector:
    """Registry of faults, consumed deterministically (first match wins)."""

    def __init__(self, specs: Optional[Iterable[Any]] = None) -> None:
        self._specs: List[FaultSpec] = []
        for spec in specs or []:
            self.register(spec)

    # ------------------------------------------------------------------ setup
    def register(self, spec: Any) -> FaultSpec:
        """Register a fault from a FaultSpec or a plain mapping."""
        if isinstance(spec, FaultSpec):
            fault = spec
        elif isinstance(spec, str):
            fault = FaultSpec(kind=spec)
        elif isinstance(spec, dict):
            payload = dict(spec)
            kind = payload.pop("kind", None)
            if not kind:
                raise ValueError("fault spec requires a 'kind'")
            fault = FaultSpec(kind=kind, **payload)
        else:
            raise TypeError(f"unsupported fault spec: {type(spec).__name__}")
        if fault.kind not in FAULT_KINDS:
            raise ValueError(f"unknown fault kind {fault.kind!r}; expected one of {sorted(FAULT_KINDS)}")
        if fault.times <= 0:
            return fault
        self._specs.append(fault)
        return fault

    def add(self, kind: str, *, times: int = 1, target: Optional[str] = None, **payload: Any) -> FaultSpec:
        return self.register(FaultSpec(kind=kind, times=times, target=target, payload=payload))

    @classmethod
    def from_config(cls, config: Any) -> "FaultInjector":
        """Build an injector from a list of mappings (e.g. workflow inputs)."""
        injector = cls()
        if not config:
            return injector
        if isinstance(config, dict):
            for target, spec in config.items():
                if isinstance(spec, dict):
                    merged = dict(spec)
                    merged.setdefault("target", target)
                    injector.register(merged)
                else:
                    injector.register(FaultSpec(kind=str(spec), target=target))
            return injector
        for spec in config:
            injector.register(spec)
        return injector

    # ------------------------------------------------------------- consumption
    def next_for(
        self,
        target: Optional[str],
        kinds: Optional[Set[str]] = None,
        include_wildcards: bool = True,
    ) -> Optional[FaultSpec]:
        """Return (and consume) the next applicable fault for target."""
        candidates = [spec for spec in self._specs if kinds is None or spec.kind in kinds]
        if not candidates:
            return None
        exact = [spec for spec in candidates if spec.target is not None and spec.target == target]
        wildcards = [spec for spec in candidates if spec.target in (None, "*")]
        chosen = None
        for group in ([exact, wildcards] if include_wildcards else [exact]):
            if group:
                chosen = group[0]
                break
        if chosen is None:
            return None
        chosen.times -= 1
        if chosen.times <= 0:
            self._specs.remove(chosen)
        return chosen

    def pending(self) -> List[dict]:
        return [spec.to_dict() for spec in self._specs]

    def __len__(self) -> int:
        return len(self._specs)
