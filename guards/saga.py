"""Saga compensation stack.

Committed side effects are pushed onto the compensation stack in the order
they were actually committed (compensation_log.comp_id is the commit order).
When the run has to be undone, the stack is popped in reverse, so the last
committed side effect is compensated first.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from engine.state import ActionStatus, CompensationStatus

from .retry import CircuitBreaker, CircuitBreakerConfig, RetryPolicy, execute_with_retry


@dataclass
class CompensationEntry:
    comp_id: int
    action_name: str
    compensator: Optional[str]
    compensable: bool
    status: str
    ledger_id: Optional[int] = None
    error: Optional[str] = None
    result: Optional[Dict[str, Any]] = None


@dataclass
class CompensationOutcome:
    succeeded: bool
    entries: List[CompensationEntry] = field(default_factory=list)
    interventions: List[Dict[str, Any]] = field(default_factory=list)
    compensated_count: int = 0

    def to_dict(self) -> dict:
        return {
            "succeeded": self.succeeded,
            "compensated_count": self.compensated_count,
            "entries": [entry.__dict__ for entry in self.entries],
            "interventions": self.interventions,
        }


class SagaManager:
    def __init__(
        self,
        store: Any,
        registry: Any,
        *,
        policy: Optional[RetryPolicy] = None,
        breaker: Optional[CircuitBreaker] = None,
        breaker_config: Optional[CircuitBreakerConfig] = None,
    ) -> None:
        self.store = store
        self.registry = registry
        self.policy = policy or RetryPolicy(max_attempts=2, base_delay=0.02)
        self.breaker = breaker
        self.breaker_config = breaker_config or (
            breaker.config if breaker is not None else CircuitBreakerConfig()
        )

    # ------------------------------------------------------------------ stack
    @staticmethod
    def _event(context: Any, kind: str, node_id: str, message: str) -> None:
        """Append a compensation event to the run timeline (execution order)."""
        if context is None:
            return
        timeline = context.setdefault("timeline", [])
        timeline.append(
            {
                "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()),
                "kind": kind,
                "node_id": node_id,
                "message": message,
            }
        )

    def register(
        self,
        *,
        run_id: str,
        node_id: str,
        action_name: str,
        compensator: Optional[str],
        compensable: bool,
        ledger_id: int,
    ) -> int:
        """Push a committed side effect onto the compensation stack."""
        return self.store.push_compensation(
            run_id=run_id,
            ledger_id=ledger_id,
            node_id=node_id,
            action_name=action_name,
            compensator=compensator,
            compensable=compensable,
        )

    # ------------------------------------------------------------ compensation
    async def compensate(
        self,
        run_id: str,
        injector: Any = None,
        context: Any = None,
    ) -> CompensationOutcome:
        """Pop the stack in reverse commit order and compensate every entry."""
        # The breaker is scoped to this compensation phase: a failure in one run
        # must never poison the next run.
        breaker = self.breaker or CircuitBreaker(self.breaker_config)
        rows = self.store.list_compensations(run_id)
        entries: List[CompensationEntry] = []
        interventions: List[Dict[str, Any]] = []
        succeeded = True
        compensated_count = 0

        for row in reversed(rows):
            action_name = row["action_name"]
            compensator = row.get("compensator")
            compensable = bool(row.get("compensable"))
            comp_id = int(row["comp_id"])
            ledger_id = row.get("ledger_id")
            node_id = row.get("node_id") or ""
            settled = row.get("status")

            if settled in (
                CompensationStatus.COMPENSATED.value,
                CompensationStatus.SKIPPED_NON_COMPENSABLE.value,
            ):
                # already settled by an earlier compensation pass: never repeat
                # the external compensation action
                if settled == CompensationStatus.COMPENSATED.value:
                    compensated_count += 1
                entries.append(
                    CompensationEntry(
                        comp_id=comp_id,
                        action_name=action_name,
                        compensator=compensator,
                        compensable=compensable,
                        status=settled,
                        ledger_id=ledger_id,
                        error=row.get("error"),
                    )
                )
                continue

            if not compensable:
                self.store.update_compensation(
                    comp_id,
                    CompensationStatus.SKIPPED_NON_COMPENSABLE.value,
                    error="irreversible side effect",
                )
                entries.append(
                    CompensationEntry(
                        comp_id=comp_id,
                        action_name=action_name,
                        compensator=compensator,
                        compensable=False,
                        status=CompensationStatus.SKIPPED_NON_COMPENSABLE.value,
                        ledger_id=ledger_id,
                        error="irreversible side effect",
                    )
                )
                interventions.append(
                    {
                        "action": action_name,
                        "node_id": node_id,
                        "reason": "irreversible side effect - manual intervention required",
                        "comp_id": comp_id,
                    }
                )
                succeeded = False
                self._event(context, "compensation.skipped", node_id, action_name)
                continue

            if not compensator or not self.registry.has(compensator):
                reason = f"no compensation action registered for {action_name!r}"
                self.store.update_compensation(comp_id, CompensationStatus.FAILED.value, error=reason)
                entries.append(
                    CompensationEntry(
                        comp_id=comp_id,
                        action_name=action_name,
                        compensator=compensator,
                        compensable=True,
                        status=CompensationStatus.FAILED.value,
                        ledger_id=ledger_id,
                        error=reason,
                    )
                )
                interventions.append(
                    {
                        "action": action_name,
                        "node_id": node_id,
                        "reason": reason,
                        "comp_id": comp_id,
                    }
                )
                succeeded = False
                continue

            original = self.store.get_action(ledger_id) if ledger_id is not None else None
            original_params = json.loads((original or {}).get("params_json") or "{}")
            original_result = json.loads((original or {}).get("result_json") or "{}")
            spec = self.registry.get(compensator)

            async def _attempt(attempt: int, _spec=spec, _params=original_params, _result=original_result):
                ctx = self.registry.make_context(
                    run_id=run_id,
                    node_id=node_id,
                    action=_spec.name,
                    params=_params,
                    original=_result,
                    injector=injector,
                )
                ctx.attempt = attempt
                return await _spec.handler(ctx)

            try:
                result = await execute_with_retry(
                    _attempt,
                    policy=self.policy,
                    breaker=breaker,
                    key=compensator,
                )
            except Exception as exc:
                reason = f"{type(exc).__name__}: {exc}"
                self.store.update_compensation(comp_id, CompensationStatus.FAILED.value, error=reason)
                entries.append(
                    CompensationEntry(
                        comp_id=comp_id,
                        action_name=action_name,
                        compensator=compensator,
                        compensable=True,
                        status=CompensationStatus.FAILED.value,
                        ledger_id=ledger_id,
                        error=reason,
                    )
                )
                interventions.append(
                    {
                        "action": action_name,
                        "compensator": compensator,
                        "node_id": node_id,
                        "reason": reason,
                        "comp_id": comp_id,
                    }
                )
                succeeded = False
                continue

            self.store.update_compensation(comp_id, CompensationStatus.COMPENSATED.value)
            self._event(context, "compensation.executed", node_id, action_name)
            if ledger_id is not None:
                self.store.mark_action_compensated(ledger_id, ActionStatus.COMPENSATED.value)
            compensated_count += 1
            entries.append(
                CompensationEntry(
                    comp_id=comp_id,
                    action_name=action_name,
                    compensator=compensator,
                    compensable=True,
                    status=CompensationStatus.COMPENSATED.value,
                    ledger_id=ledger_id,
                    result=result if isinstance(result, dict) else {"value": result},
                )
            )

        return CompensationOutcome(
            succeeded=succeeded,
            entries=entries,
            interventions=interventions,
            compensated_count=compensated_count,
        )
