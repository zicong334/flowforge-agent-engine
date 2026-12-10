"""Task / node / action state machine for the FlowForge Agent Engine.

Run status machine (as required by the project brief):

    PENDING -> RUNNING -> (RETRYING ->) RUNNING -> SUCCEEDED
                       -> WAITING_APPROVAL -> RUNNING   (approval granted)
                       -> WAITING_APPROVAL -> ROLLED_BACK / COMPENSATION_FAILED (approval rejected)
                       -> FAILED                        (no side effect to compensate)
                       -> ROLLED_BACK                   (all committed side effects compensated)
                       -> COMPENSATION_FAILED           (irreversible or failing compensation)
"""
from __future__ import annotations

from enum import Enum


class RunStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    WAITING_APPROVAL = "WAITING_APPROVAL"
    RETRYING = "RETRYING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    ROLLED_BACK = "ROLLED_BACK"
    COMPENSATION_FAILED = "COMPENSATION_FAILED"


class NodeStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    WAITING_APPROVAL = "WAITING_APPROVAL"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"
    COMPENSATED = "COMPENSATED"
    COMPENSATION_FAILED = "COMPENSATION_FAILED"


class ActionStatus(str, Enum):
    IN_FLIGHT = "IN_FLIGHT"
    COMMITTED = "COMMITTED"
    FAILED = "FAILED"
    COMPENSATED = "COMPENSATED"
    COMPENSATION_FAILED = "COMPENSATION_FAILED"


class CompensationStatus(str, Enum):
    PENDING = "PENDING"
    COMPENSATED = "COMPENSATED"
    FAILED = "FAILED"
    SKIPPED_NON_COMPENSABLE = "SKIPPED_NON_COMPENSABLE"


class ApprovalStatus(str, Enum):
    PENDING = "PENDING"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"
    CANCELLED = "CANCELLED"


TERMINAL_RUN_STATUSES = frozenset(
    {
        RunStatus.SUCCEEDED,
        RunStatus.FAILED,
        RunStatus.ROLLED_BACK,
        RunStatus.COMPENSATION_FAILED,
    }
)

#: Legal transitions, enforced at runtime by :meth:`Store.update_run`.
#: Self transitions (old == new) are always allowed: writers may re-assert the
#: current status while refreshing other fields.
RUN_STATUS_TRANSITIONS: dict[RunStatus, set[RunStatus]] = {
    RunStatus.PENDING: {RunStatus.RUNNING, RunStatus.FAILED},
    RunStatus.RUNNING: {
        RunStatus.RUNNING,
        RunStatus.RETRYING,
        RunStatus.WAITING_APPROVAL,
        RunStatus.SUCCEEDED,
        RunStatus.FAILED,
        RunStatus.ROLLED_BACK,
        RunStatus.COMPENSATION_FAILED,
    },
    RunStatus.RETRYING: {RunStatus.RUNNING, RunStatus.FAILED, RunStatus.ROLLED_BACK, RunStatus.COMPENSATION_FAILED},
    RunStatus.WAITING_APPROVAL: {
        RunStatus.RUNNING,
        RunStatus.FAILED,
        RunStatus.ROLLED_BACK,
        RunStatus.COMPENSATION_FAILED,
    },
    RunStatus.SUCCEEDED: set(),
    RunStatus.FAILED: set(),
    RunStatus.ROLLED_BACK: set(),
    RunStatus.COMPENSATION_FAILED: set(),
}


def is_legal_run_transition(old: RunStatus, new: RunStatus) -> bool:
    """True when ``old -> new`` is a legal edge of the run status machine.

    A missing key (unknown status) is treated as illegal, never as permissive.
    """
    if old == new:
        return True
    return new in RUN_STATUS_TRANSITIONS.get(old, set())
