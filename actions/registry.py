"""Business action registry.

Every action declares its metadata once (compensator, compensability, side
effect semantics, risk level). The runner, the Saga manager and the static
workflow validator all read that single declaration.

Action pairs shipped with the engine:

    create_change_ticket    <-> close_change_ticket
    update_rollout_config   <-> revert_rollout_config
    trigger_release_webhook <-> trigger_rollback_webhook
    run_preflight_check     (read only, no compensation needed)
    send_oncall_alert       (irreversible, compensable=false)
    archive_audit_summary   (irreversible, compensable=false)
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

from engine.errors import (
    ActionNotFound,
    ActionServerError,
    ActionTimeoutError,
    AuthenticationError,
    BusinessRuleError,
    InvalidParameterError,
    RateLimitError,
)

from .faults import FaultInjector
from .mock_service import MockDeployService

_ACTION_FAULT_KINDS = {
    "timeout",
    "http_429",
    "http_500",
    "business_error",
    "invalid_params",
    "auth_error",
    "compensation_failure",
}


@dataclass
class ActionContext:
    """Everything an action handler needs."""

    run_id: str
    node_id: str
    action: str
    params: Dict[str, Any] = field(default_factory=dict)
    service: Optional[MockDeployService] = None
    injector: Optional[FaultInjector] = None
    attempt: int = 1
    idempotency_key: str = ""
    original: Dict[str, Any] = field(default_factory=dict)
    original_params: Dict[str, Any] = field(default_factory=dict)
    extra: Dict[str, Any] = field(default_factory=dict)


@dataclass
class ActionSpec:
    """Metadata + handler of a single business action."""

    name: str
    description: str
    handler: Callable[[ActionContext], Awaitable[Dict[str, Any]]]
    compensator: Optional[str] = None
    compensable: bool = True
    side_effecting: bool = True
    high_risk: bool = False
    max_attempts: int = 3
    timeout_s: float = 5.0
    invocable: bool = True
    role: str = "action"
    # The parameter contract the worker agent has to satisfy. It is injected into
    # the worker prompt and validated against the produced spec, so a real model
    # can no longer answer with an empty or differently shaped `params` object.
    required_params: Tuple[str, ...] = ()
    optional_params: Dict[str, str] = field(default_factory=dict)

    def param_contract(self) -> Dict[str, Any]:
        """Machine readable parameter contract for prompts and validation."""
        return {
            "required": list(self.required_params),
            "optional": dict(self.optional_params),
        }


class ActionRegistry:
    def __init__(
        self,
        service: Optional[MockDeployService] = None,
        injector: Optional[FaultInjector] = None,
    ) -> None:
        self._actions: Dict[str, ActionSpec] = {}
        self.service = service
        self.injector = injector if injector is not None else FaultInjector()

    # -------------------------------------------------------------- registry
    def register(self, spec: ActionSpec) -> ActionSpec:
        self._actions[spec.name] = spec
        return spec

    def get(self, name: str) -> ActionSpec:
        try:
            return self._actions[name]
        except KeyError as exc:
            raise ActionNotFound(f"action {name!r} is not registered") from exc

    def has(self, name: str) -> bool:
        return name in self._actions

    def names(self) -> List[str]:
        return sorted(self._actions)

    def specs(self) -> List[ActionSpec]:
        return [self._actions[name] for name in self.names()]

    def invokable_names(self) -> List[str]:
        return [spec.name for spec in self.specs() if spec.invocable]

    # ---------------------------------------------------------------- context
    def make_context(
        self,
        *,
        run_id: str,
        node_id: str,
        action: str,
        params: Optional[Dict[str, Any]] = None,
        original: Optional[Dict[str, Any]] = None,
        injector: Optional[FaultInjector] = None,
        attempt: int = 1,
        idempotency_key: str = "",
    ) -> ActionContext:
        return ActionContext(
            run_id=run_id,
            node_id=node_id,
            action=action,
            params=dict(params or {}),
            service=self.service,
            injector=injector if injector is not None else self.injector,
            attempt=attempt,
            idempotency_key=idempotency_key,
            original=dict(original or {}),
        )

    # ------------------------------------------------------------- fault hook
    @staticmethod
    def apply_injected_fault(ctx: ActionContext) -> None:
        """Raise the configured simulated fault (if any) for this action."""
        injector = ctx.injector
        if injector is None:
            return
        fault = injector.next_for(ctx.action, _ACTION_FAULT_KINDS, include_wildcards=False)
        if fault is None:
            fault = injector.next_for(ctx.node_id, _ACTION_FAULT_KINDS, include_wildcards=False)
        if fault is None:
            fault = injector.next_for(ctx.action, _ACTION_FAULT_KINDS)
        if fault is None:
            return
        message = fault.message or f"injected {fault.kind} fault on {ctx.action}"
        if fault.kind == "timeout":
            raise ActionTimeoutError(message, action=ctx.action)
        if fault.kind == "http_429":
            raise RateLimitError(message, action=ctx.action)
        if fault.kind == "http_500":
            raise ActionServerError(message, action=ctx.action)
        if fault.kind == "business_error":
            raise BusinessRuleError(message, action=ctx.action)
        if fault.kind == "invalid_params":
            raise InvalidParameterError(message, action=ctx.action)
        if fault.kind == "auth_error":
            raise AuthenticationError(message, action=ctx.action)
        if fault.kind == "compensation_failure":
            raise ActionServerError(f"compensation failed: {message}", action=ctx.action)


# --------------------------------------------------------------------- actions
async def _create_change_ticket(ctx: ActionContext) -> Dict[str, Any]:
    ActionRegistry.apply_injected_fault(ctx)
    params = ctx.params or {}
    return ctx.service.create_change_ticket(
        title=params.get("title") or "release change request",
        owner=params.get("owner") or "oncall",
        env=params.get("env") or "prod",
        client_token=ctx.idempotency_key,
    )


async def _close_change_ticket(ctx: ActionContext) -> Dict[str, Any]:
    ActionRegistry.apply_injected_fault(ctx)
    ticket_id = ctx.params.get("ticket_id") or ctx.original.get("ticket_id")
    if not ticket_id:
        raise BusinessRuleError("cannot close a change ticket without its id", action=ctx.action)
    return ctx.service.close_change_ticket(ticket_id=ticket_id)


async def _run_preflight_check(ctx: ActionContext) -> Dict[str, Any]:
    ActionRegistry.apply_injected_fault(ctx)
    params = ctx.params or {}
    return ctx.service.run_preflight_check(
        service=params.get("service") or "core-api",
        env=params.get("env") or "prod",
    )


async def _update_rollout_config(ctx: ActionContext) -> Dict[str, Any]:
    ActionRegistry.apply_injected_fault(ctx)
    params = ctx.params or {}
    return ctx.service.update_rollout_config(
        service=params.get("service") or "core-api",
        version=params.get("version") or "v2",
        traffic_percent=int(params.get("traffic_percent") or 10),
        client_token=ctx.idempotency_key,
    )


async def _revert_rollout_config(ctx: ActionContext) -> Dict[str, Any]:
    ActionRegistry.apply_injected_fault(ctx)
    service = (ctx.params or {}).get("service") or ctx.original.get("service") or "core-api"
    return ctx.service.revert_rollout_config(service=service)


async def _trigger_release_webhook(ctx: ActionContext) -> Dict[str, Any]:
    ActionRegistry.apply_injected_fault(ctx)
    params = ctx.params or {}
    return ctx.service.trigger_release_webhook(
        service=params.get("service") or "core-api",
        version=params.get("version") or "v2",
        client_token=ctx.idempotency_key,
    )


async def _trigger_rollback_webhook(ctx: ActionContext) -> Dict[str, Any]:
    ActionRegistry.apply_injected_fault(ctx)
    params = ctx.params or {}
    return ctx.service.trigger_rollback_webhook(
        service=params.get("service") or "core-api",
        version=params.get("version") or "v2",
        client_token=ctx.idempotency_key,
    )


async def _send_oncall_alert(ctx: ActionContext) -> Dict[str, Any]:
    ActionRegistry.apply_injected_fault(ctx)
    params = ctx.params or {}
    return ctx.service.send_oncall_alert(
        message=params.get("message") or "release needs attention",
        channel=params.get("channel") or "oncall",
        severity=params.get("severity") or "sev2",
        client_token=ctx.idempotency_key,
    )


async def _archive_audit_summary(ctx: ActionContext) -> Dict[str, Any]:
    ActionRegistry.apply_injected_fault(ctx)
    params = ctx.params or {}
    return ctx.service.archive_audit_summary(
        run_id=params.get("run_id", ctx.run_id),
        content=params.get("content", "audit summary"),
        client_token=ctx.idempotency_key,
    )


def build_default_registry(
    service: MockDeployService,
    injector: Optional[FaultInjector] = None,
) -> ActionRegistry:
    """Build the registry with the five built-in action pairs."""
    registry = ActionRegistry(service=service, injector=injector)

    registry.register(
        ActionSpec(
            name="create_change_ticket",
            description="Open a change ticket for the release window",
            handler=_create_change_ticket,
            compensator="close_change_ticket",
            compensable=True,
            side_effecting=True,
            required_params=("title",),
            optional_params={"env": "target environment", "owner": "ticket owner"},
        )
    )
    registry.register(
        ActionSpec(
            name="close_change_ticket",
            description="Cancel a previously opened change ticket",
            handler=_close_change_ticket,
            compensable=False,
            side_effecting=True,
            invocable=False,
            role="compensator",
            required_params=("ticket_id",),
        )
    )
    registry.register(
        ActionSpec(
            name="run_preflight_check",
            description="Read-only preflight verification of the target service",
            handler=_run_preflight_check,
            compensator=None,
            compensable=False,
            side_effecting=False,
            required_params=("service",),
            optional_params={"env": "target environment"},
        )
    )
    registry.register(
        ActionSpec(
            name="update_rollout_config",
            description="Shift the canary traffic percentage to a new version",
            handler=_update_rollout_config,
            compensator="revert_rollout_config",
            compensable=True,
            side_effecting=True,
            required_params=("service", "version"),
            optional_params={"traffic_percent": "canary traffic percentage"},
        )
    )
    registry.register(
        ActionSpec(
            name="revert_rollout_config",
            description="Restore the previous rollout configuration",
            handler=_revert_rollout_config,
            compensable=False,
            side_effecting=True,
            invocable=False,
            role="compensator",
            required_params=("service",),
        )
    )
    registry.register(
        ActionSpec(
            name="trigger_release_webhook",
            description="Trigger the production release webhook",
            handler=_trigger_release_webhook,
            compensator="trigger_rollback_webhook",
            compensable=True,
            side_effecting=True,
            high_risk=True,
            required_params=("service", "version"),
        )
    )
    registry.register(
        ActionSpec(
            name="trigger_rollback_webhook",
            description="Trigger the automatic rollback webhook",
            handler=_trigger_rollback_webhook,
            compensable=False,
            side_effecting=True,
            # Unlike close_change_ticket / revert_rollout_config this one is also a
            # legitimate *forward* business action: a workflow may call it
            # explicitly as an emergency stop-loss step (see the
            # auto_rollback_on_failure template). It therefore stays invocable.
            invocable=True,
            # Invoked forward it changes production traffic, so it is a high risk
            # action and is gated by the same human approval rule as the release
            # webhook. A node may still opt out explicitly with
            # config.approval_required = false.
            high_risk=True,
            role="compensator",
            required_params=("service", "version"),
        )
    )
    registry.register(
        ActionSpec(
            name="send_oncall_alert",
            description="Page the on-call engineer (irreversible)",
            handler=_send_oncall_alert,
            compensator=None,
            compensable=False,
            side_effecting=True,
            required_params=("message",),
            optional_params={"channel": "alert channel", "severity": "alert severity"},
        )
    )
    registry.register(
        ActionSpec(
            name="archive_audit_summary",
            description="Archive the audit summary (irreversible)",
            handler=_archive_audit_summary,
            compensator=None,
            compensable=False,
            side_effecting=True,
            required_params=("content",),
            optional_params={"run_id": "run the summary belongs to"},
        )
    )
    return registry
