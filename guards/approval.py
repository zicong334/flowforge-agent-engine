"""Human approval gate.

The decision transition is a single conditional UPDATE, so two operators
racing on the same approval can never both win: the loser receives a
ConcurrentApprovalError instead of a silent overwrite.
"""
from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from engine.errors import ConcurrentApprovalError
from engine.state import ApprovalStatus


@dataclass
class ApprovalRecord:
    approval_id: str
    run_id: str
    node_id: str
    action_name: Optional[str] = None
    status: str = ApprovalStatus.PENDING.value
    payload: Dict[str, Any] = field(default_factory=dict)
    comment: Optional[str] = None
    decided_by: Optional[str] = None
    requested_at: str = ""
    decided_at: Optional[str] = None

    @classmethod
    def from_row(cls, row: Dict[str, Any]) -> "ApprovalRecord":
        payload: Dict[str, Any] = {}
        try:
            payload = json.loads(row.get("payload_json") or "{}")
        except (ValueError, TypeError):
            payload = {}
        return cls(
            approval_id=row["approval_id"],
            run_id=row["run_id"],
            node_id=row["node_id"],
            action_name=row.get("action_name"),
            status=row.get("status", ApprovalStatus.PENDING.value),
            payload=payload,
            comment=row.get("comment"),
            decided_by=row.get("decided_by"),
            requested_at=row.get("requested_at", ""),
            decided_at=row.get("decided_at"),
        )

    def to_dict(self) -> dict:
        return {
            "approval_id": self.approval_id,
            "run_id": self.run_id,
            "node_id": self.node_id,
            "action_name": self.action_name,
            "status": self.status,
            "payload": self.payload,
            "comment": self.comment,
            "decided_by": self.decided_by,
            "requested_at": self.requested_at,
            "decided_at": self.decided_at,
        }


class ApprovalManager:
    def __init__(self, store: Any) -> None:
        self.store = store

    def request(
        self,
        *,
        run_id: str,
        node_id: str,
        action_name: Optional[str] = None,
        payload: Optional[Dict[str, Any]] = None,
    ) -> ApprovalRecord:
        approval_id = uuid.uuid4().hex
        self.store.create_approval(
            approval_id=approval_id,
            run_id=run_id,
            node_id=node_id,
            action_name=action_name,
            payload=payload or {},
        )
        row = self.store.get_approval(approval_id)
        return ApprovalRecord.from_row(row or {})

    def decide(
        self,
        approval_id: str,
        decision: str,
        actor: str = "operator",
        comment: str = "",
    ) -> ApprovalRecord:
        """Approve or reject. Raises ConcurrentApprovalError on a double decision."""
        value = ApprovalStatus(str(decision).upper()).value
        if value == ApprovalStatus.PENDING.value:
            raise ValueError("decision must be APPROVED or REJECTED")
        won = self.store.decide_approval(approval_id, value, actor=actor, comment=comment)
        if not won:
            row = self.store.get_approval(approval_id)
            if row is None:
                raise KeyError(f"unknown approval {approval_id}")
            raise ConcurrentApprovalError(
                f"approval {approval_id} was already decided as {row.get('status')!r}"
            )
        record = ApprovalRecord.from_row(self.store.get_approval(approval_id) or {})
        self.store.publish(
            record.run_id, "approval", approval_id=approval_id, node_id=record.node_id,
            status=record.status, decided_by=actor,
        )
        return record

    def get(self, approval_id: str) -> Optional[ApprovalRecord]:
        row = self.store.get_approval(approval_id)
        return ApprovalRecord.from_row(row) if row else None

    def latest_for_node(self, run_id: str, node_id: str) -> Optional[ApprovalRecord]:
        row = self.store.latest_approval(run_id, node_id)
        return ApprovalRecord.from_row(row) if row else None

    def list(self, run_id: str) -> List[ApprovalRecord]:
        return [ApprovalRecord.from_row(row) for row in self.store.list_approvals(run_id)]

    def pending(self, run_id: str) -> List[ApprovalRecord]:
        return [item for item in self.list(run_id) if item.status == ApprovalStatus.PENDING.value]
