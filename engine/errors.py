"""Typed error hierarchy.

The retry semantics are driven by the error class:

* retryable   - transient faults (timeout / HTTP 429 / HTTP 500) -> exponential backoff
* non retryable - invalid parameters, authentication, business rule violations -> fail fast
"""
from __future__ import annotations


class FlowForgeError(Exception):
    """Base class for every error raised by the engine."""

    def __init__(self, message: str = "", **details: object) -> None:
        super().__init__(message)
        self.message = message
        self.details = details

    def to_dict(self) -> dict:
        return {"error": type(self).__name__, "message": self.message, "details": self.details}


class WorkflowValidationError(FlowForgeError):
    """Raised when a workflow DSL document fails static validation."""

    def __init__(self, message: str = "", issues: list | None = None) -> None:
        super().__init__(message)
        self.issues = issues or []


class DagValidationError(WorkflowValidationError):
    """Raised for structural DAG problems (cycles, orphans, unknown actions...)."""

    def __init__(self, issues: list) -> None:
        pretty = "; ".join(f"{i.get('code')}: {i.get('message')}" for i in issues)
        super().__init__(f"workflow failed DAG validation ({len(issues)} issue(s)): {pretty}", issues)


class SchemaValidationError(FlowForgeError):
    """The LLM output could not be coerced into the requested Pydantic schema."""


class LLMProviderError(FlowForgeError):
    """The LLM provider itself failed (transport, auth, empty response)."""


class ActionError(FlowForgeError):
    """Base class for action execution failures."""

    retryable: bool = False

    def __init__(self, message: str = "", *, action: str | None = None, retryable: bool | None = None, **details: object) -> None:
        super().__init__(message, **details)
        self.action = action
        if retryable is not None:
            self.retryable = retryable


class TransientActionError(ActionError):
    """Transient fault - the very same call may succeed later."""

    retryable = True


class ActionTimeoutError(TransientActionError):
    """Network / execution timeout."""


class RateLimitError(TransientActionError):
    """HTTP 429 - back off and retry."""


class ActionServerError(TransientActionError):
    """HTTP 500 - back off and retry."""


class InvalidParameterError(ActionError):
    """Invalid parameters - never retried."""

    retryable = False


class AuthenticationError(ActionError):
    """Authentication / authorization failure - never retried."""

    retryable = False


class BusinessRuleError(ActionError):
    """Unrecoverable business violation - never retried."""

    retryable = False


class CircuitOpenError(ActionError):
    """The per-action circuit breaker is open - fail fast."""

    retryable = False


class ActionNotFound(FlowForgeError):
    """The requested action name is not registered."""


class IdempotencyCollisionError(FlowForgeError):
    """A concurrent request with the same idempotency key never settled."""


class ConcurrentApprovalError(FlowForgeError):
    """An approval was already decided by somebody else."""


class CompensationError(FlowForgeError):
    """Compensation could not complete."""


class InvalidRunStateError(FlowForgeError):
    """The run is in a terminal state and cannot be resumed or driven further."""


class ApprovalNotFoundError(FlowForgeError):
    """The approval does not exist or does not belong to the given run."""


class ApprovalRejected(FlowForgeError):
    """A human gate explicitly rejected the action."""


class IllegalTransitionError(FlowForgeError):
    """A run status write that is not an edge of RUN_STATUS_TRANSITIONS."""
