"""Reliability guardrails: idempotency, retry/circuit-breaker, Saga, approval."""
from .approval import ApprovalManager, ApprovalRecord
from .idempotency import IdempotencyGuard, IdempotencyOutcome
from .retry import CircuitBreaker, CircuitBreakerConfig, RetryPolicy, execute_with_retry
from .saga import CompensationEntry, CompensationOutcome, SagaManager

__all__ = [
    "ApprovalManager",
    "ApprovalRecord",
    "CircuitBreaker",
    "CircuitBreakerConfig",
    "CompensationEntry",
    "CompensationOutcome",
    "IdempotencyGuard",
    "IdempotencyOutcome",
    "RetryPolicy",
    "SagaManager",
    "execute_with_retry",
]
