"""Idempotency guard.

The action ledger holds a UNIQUE index on idempotency_key. The first caller
wins the INSERT and performs the side effect; every other caller (duplicate
submission, concurrent collision, crash resume) observes the recorded result
instead of repeating the side effect.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, Optional

from engine.errors import ActionError, IdempotencyCollisionError
from engine.state import ActionStatus


@dataclass
class IdempotencyOutcome:
    executed: bool
    deduplicated: bool
    result: Dict[str, Any] = field(default_factory=dict)
    ledger_id: int = 0
    attempts: int = 0
    idempotency_key: str = ""


class IdempotencyGuard:
    def __init__(
        self,
        store: Any,
        *,
        wait_timeout: float = 15.0,
        poll_interval: float = 0.05,
        lease_seconds: float = 60.0,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.store = store
        self.wait_timeout = float(wait_timeout)
        self.poll_interval = float(poll_interval)
        self.lease_seconds = float(lease_seconds)
        self._sleep = sleep

    @staticmethod
    def build_key(run_id: str, node_id: str, action_name: str, params: Optional[Dict[str, Any]]) -> str:
        blob = json.dumps(
            {
                "run_id": run_id,
                "node_id": node_id,
                "action": action_name,
                "params": params or {},
            },
            sort_keys=True,
            default=str,
            ensure_ascii=False,
        )
        digest = hashlib.sha256(blob.encode("utf-8")).hexdigest()[:32]
        return f"{action_name}:{digest}"

    async def run(
        self,
        *,
        run_id: str,
        node_id: str,
        action_name: str,
        params: Optional[Dict[str, Any]],
        fn: Callable[[], Awaitable[Dict[str, Any]]],
        compensator: Optional[str] = None,
        compensable: bool = True,
        on_commit: Optional[Callable[[int, Dict[str, Any]], Awaitable[None]]] = None,
    ) -> IdempotencyOutcome:
        """Execute fn at most once for a given idempotency key.

        A key can be claimed again when the previous attempt failed or when a
        crashed IN_FLIGHT row outlived its lease; a COMMITTED row is always
        replayed from the ledger instead of repeating the side effect.
        """
        key = self.build_key(run_id, node_id, action_name, params)
        state, row = self.store.claim_action(
            run_id=run_id,
            node_id=node_id,
            action_name=action_name,
            idempotency_key=key,
            params=params or {},
            compensator=compensator,
            compensable=compensable,
            lease_seconds=self.lease_seconds,
        )

        if state == "claimed" and row is not None:
            ledger_id = int(row["ledger_id"])
            attempts = int(row.get("attempt_count") or 1)
            try:
                result = await fn()
            except Exception as exc:
                self.store.mark_action_failed(ledger_id, str(exc))
                raise
            self.store.mark_action_committed(ledger_id, result or {}, attempts)
            if on_commit is not None:
                await on_commit(ledger_id, result or {})
            return IdempotencyOutcome(
                executed=True,
                deduplicated=False,
                result=result or {},
                ledger_id=ledger_id,
                attempts=attempts,
                idempotency_key=key,
            )

        deadline = time.monotonic() + self.wait_timeout
        while True:
            current = self.store.get_action_by_key(key)
            if current is not None:
                status = current.get("status")
                if status == ActionStatus.COMMITTED.value:
                    return IdempotencyOutcome(
                        executed=False,
                        deduplicated=True,
                        result=json.loads(current.get("result_json") or "{}"),
                        ledger_id=int(current["ledger_id"]),
                        attempts=int(current.get("attempt_count") or 1),
                        idempotency_key=key,
                    )
                if status == ActionStatus.FAILED.value:
                    raise ActionError(
                        f"previous attempt of {action_name} failed: {current.get('error')}",
                        action=action_name,
                    )
            if time.monotonic() >= deadline:
                raise IdempotencyCollisionError(
                    f"idempotency key {key} is still in flight after {self.wait_timeout}s"
                )
            await self._sleep(self.poll_interval)
