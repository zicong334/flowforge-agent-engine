"""SQLite (WAL) persistence layer.

Four logical tables, each with a dedicated responsibility:

    workflow_runs   - one row per workflow run (the task state machine)
    node_executions - one row per node execution (status / duration / output)
    action_ledger   - the idempotency ledger; idempotency_key carries a UNIQUE index
    compensation_log- the Saga stack; rows are pushed in real commit order

The ledger UNIQUE index is what makes concurrent duplicate submissions safe:
the second inserter simply loses the INSERT race and reuses the recorded result.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, Dict, Iterable, Iterator, List, Optional

from .errors import IllegalTransitionError
from .state import (
    ActionStatus,
    ApprovalStatus,
    CompensationStatus,
    NodeStatus,
    RunStatus,
    is_legal_run_transition,
)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS workflow_runs (
    run_id           TEXT PRIMARY KEY,
    workflow_id      TEXT NOT NULL,
    workflow_version TEXT,
    workflow_name    TEXT,
    status           TEXT NOT NULL,
    workflow_json    TEXT NOT NULL,
    inputs_json      TEXT,
    context_json     TEXT,
    error            TEXT,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    started_at       TEXT,
    finished_at      TEXT
);

CREATE TABLE IF NOT EXISTS node_executions (
    run_id      TEXT NOT NULL,
    node_id     TEXT NOT NULL,
    node_type   TEXT NOT NULL,
    status      TEXT NOT NULL,
    attempt     INTEGER NOT NULL DEFAULT 0,
    started_at  TEXT,
    finished_at TEXT,
    duration_ms REAL,
    output_json TEXT,
    error       TEXT,
    error_type  TEXT,
    PRIMARY KEY (run_id, node_id)
);

CREATE TABLE IF NOT EXISTS action_ledger (
    ledger_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id         TEXT NOT NULL,
    node_id        TEXT NOT NULL,
    action_name    TEXT NOT NULL,
    compensator    TEXT,
    compensable    INTEGER NOT NULL DEFAULT 1,
    idempotency_key TEXT NOT NULL UNIQUE,
    params_json    TEXT,
    result_json    TEXT,
    status         TEXT NOT NULL,
    error          TEXT,
    attempt_count  INTEGER NOT NULL DEFAULT 0,
    committed_at   TEXT,
    compensated_at TEXT,
    updated_at     TEXT,
    lease_expires_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_action_ledger_run ON action_ledger(run_id);

CREATE TABLE IF NOT EXISTS compensation_log (
    comp_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id        TEXT NOT NULL,
    ledger_id     INTEGER NOT NULL,
    node_id       TEXT,
    action_name   TEXT NOT NULL,
    compensator   TEXT,
    compensable   INTEGER NOT NULL DEFAULT 1,
    status        TEXT NOT NULL,
    error         TEXT,
    submitted_at  TEXT NOT NULL,
    finished_at   TEXT
);
CREATE INDEX IF NOT EXISTS idx_compensation_run ON compensation_log(run_id);

CREATE TABLE IF NOT EXISTS approvals (
    approval_id  TEXT PRIMARY KEY,
    run_id       TEXT NOT NULL,
    node_id      TEXT NOT NULL,
    action_name  TEXT,
    status       TEXT NOT NULL,
    payload_json TEXT,
    comment      TEXT,
    decided_by   TEXT,
    requested_at TEXT NOT NULL,
    decided_at   TEXT
);
CREATE INDEX IF NOT EXISTS idx_approvals_run ON approvals(run_id);
"""

_RUN_FIELDS = {
    "workflow_id",
    "workflow_version",
    "workflow_name",
    "status",
    "workflow_json",
    "inputs_json",
    "context_json",
    "error",
    "updated_at",
    "started_at",
    "finished_at",
}


def utcnow() -> str:
    """UTC timestamp, ISO-8601 with milliseconds."""
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + f".{int((time.time() % 1) * 1000):03d}Z"


def utcnow_in(seconds: float) -> str:
    """UTC timestamp `seconds` in the future (used for idempotency leases)."""
    moment = time.time() + float(seconds)
    return (
        time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(moment))
        + f".{int((moment % 1) * 1000):03d}Z"
    )


class Store:
    """Thread-safe SQLite store (one connection per operation)."""

    def __init__(self, path: str | os.PathLike, *, busy_timeout_ms: int = 5000) -> None:
        self.path = str(path)
        self.busy_timeout_ms = int(busy_timeout_ms)
        self._local = threading.local()
        self._journal_mode = "delete"
        #: optional engine.events.EventHub, attached by WorkflowRunner.
        self.events: Any = None
        self._ensure_parent()
        self._init_schema()

    def publish(self, run_id: str, kind: str, **fields: Any) -> None:
        """Best-effort state-change telemetry; never breaks a committed write."""
        hub = self.events
        if hub is None:
            return
        try:
            event = {"kind": kind, "run_id": run_id, "ts": utcnow()}
            event.update(fields)
            hub.publish(run_id, event)
        except Exception:  # noqa: BLE001 - telemetry is strictly best effort
            pass

    # ------------------------------------------------------------- connections
    def _ensure_parent(self) -> None:
        parent = os.path.dirname(os.path.abspath(self.path))
        if parent:
            os.makedirs(parent, exist_ok=True)

    def connect(self) -> sqlite3.Connection:
        """Return the connection bound to the current thread (created on demand)."""
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            return conn
        conn = sqlite3.connect(
            self.path,
            timeout=self.busy_timeout_ms / 1000.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout={self.busy_timeout_ms}")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        self._local.conn = conn
        return conn

    @contextmanager
    def session(self) -> Iterator[sqlite3.Connection]:
        yield self.connect()

    def close(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None

    def _init_schema(self) -> None:
        with self.session() as conn:
            mode = conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]
            self._journal_mode = mode
            conn.executescript(_SCHEMA)
            self._migrate(conn)

    @staticmethod
    def _migrate(conn: sqlite3.Connection) -> None:
        """Add columns that newer releases introduced (WAL databases persist)."""
        wanted = {
            "action_ledger": {
                "updated_at": "TEXT",
                "lease_expires_at": "TEXT",
            },
        }
        for table, columns in wanted.items():
            existing = {
                row["name"] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
            for column, decl in columns.items():
                if column not in existing:
                    conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {decl}")

    # ------------------------------------------------------------------ utils
    def journal_mode(self) -> str:
        with self.session() as conn:
            return conn.execute("PRAGMA journal_mode").fetchone()[0]

    def busy_timeout(self) -> int:
        with self.session() as conn:
            return int(conn.execute("PRAGMA busy_timeout").fetchone()[0])

    def table_names(self) -> List[str]:
        with self.session() as conn:
            rows = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
            ).fetchall()
        return [row["name"] for row in rows]

    # ------------------------------------------------------------- run table
    def create_run(self, run_id: str, workflow: Any, inputs: Dict[str, Any]) -> None:
        payload = workflow.to_dict() if hasattr(workflow, "to_dict") else dict(workflow)
        now = utcnow()
        with self.session() as conn:
            conn.execute(
                """
                INSERT INTO workflow_runs
                    (run_id, workflow_id, workflow_version, workflow_name, status,
                     workflow_json, inputs_json, context_json, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    str(payload.get("id", "unknown")),
                    str(payload.get("version", "1.0")),
                    str(payload.get("name", "")),
                    RunStatus.PENDING.value,
                    json.dumps(payload, ensure_ascii=False),
                    json.dumps(inputs or {}, ensure_ascii=False),
                    json.dumps({}, ensure_ascii=False),
                    now,
                    now,
                ),
            )

    def update_run(self, run_id: str, *, force: bool = False, **fields: Any) -> None:
        allowed = {key: value for key, value in fields.items() if key in _RUN_FIELDS}
        if not allowed:
            return
        allowed.setdefault("updated_at", utcnow())
        if "status" in allowed and isinstance(allowed["status"], RunStatus):
            allowed["status"] = allowed["status"].value
        assignments = ", ".join(f"{key} = ?" for key in allowed)
        with self.session() as conn:
            if "status" in allowed:
                new_status = str(allowed["status"])
                try:
                    new_enum = RunStatus(new_status)
                except ValueError as exc:
                    raise IllegalTransitionError(
                        f"unknown run status {new_status!r}"
                    ) from exc
                row = conn.execute(
                    "SELECT status FROM workflow_runs WHERE run_id = ?", (run_id,)
                ).fetchone()
                if row is not None and row["status"] != new_status and not force:
                    old_enum = RunStatus(row["status"])
                    if not is_legal_run_transition(old_enum, new_enum):
                        raise IllegalTransitionError(
                            f"illegal run transition {old_enum.value} -> "
                            f"{new_enum.value} for run {run_id}"
                        )
            conn.execute(
                f"UPDATE workflow_runs SET {assignments} WHERE run_id = ?",
                [*allowed.values(), run_id],
            )
        if "status" in allowed:
            self.publish(run_id, "run", status=allowed["status"])

    def get_run(self, run_id: str) -> Optional[Dict[str, Any]]:
        with self.session() as conn:
            row = conn.execute("SELECT * FROM workflow_runs WHERE run_id = ?", (run_id,)).fetchone()
        return dict(row) if row else None

    def list_runs(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self.session() as conn:
            rows = conn.execute(
                "SELECT * FROM workflow_runs ORDER BY created_at DESC, rowid DESC LIMIT ?",
                (int(limit),),
            ).fetchall()
        return [dict(row) for row in rows]

    # ---------------------------------------------------------- node execution
    def upsert_node(self, run_id: str, node_id: str, node_type: str, **fields: Any) -> None:
        if "status" in fields and isinstance(fields["status"], NodeStatus):
            fields["status"] = fields["status"].value
        columns = (
            "status",
            "attempt",
            "started_at",
            "finished_at",
            "duration_ms",
            "output_json",
            "error",
            "error_type",
        )
        allowed = {key: value for key, value in fields.items() if key in columns}
        merged = {
            "status": str(allowed.get("status", NodeStatus.PENDING.value)),
            "attempt": int(allowed.get("attempt", 0) or 0),
            "started_at": allowed.get("started_at"),
            "finished_at": allowed.get("finished_at"),
            "duration_ms": allowed.get("duration_ms"),
            "output_json": allowed.get("output_json"),
            "error": allowed.get("error"),
            "error_type": allowed.get("error_type"),
        }
        with self.session() as conn:
            conn.execute(
                """
                INSERT INTO node_executions
                    (run_id, node_id, node_type, status, attempt, started_at, finished_at,
                     duration_ms, output_json, error, error_type)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id, node_id) DO UPDATE SET
                    node_type   = excluded.node_type,
                    status      = COALESCE(excluded.status, node_executions.status),
                    attempt     = MAX(node_executions.attempt, COALESCE(excluded.attempt, 0)),
                    started_at  = COALESCE(excluded.started_at, node_executions.started_at),
                    finished_at = COALESCE(excluded.finished_at, node_executions.finished_at),
                    duration_ms = COALESCE(excluded.duration_ms, node_executions.duration_ms),
                    output_json = COALESCE(excluded.output_json, node_executions.output_json),
                    error       = COALESCE(excluded.error, node_executions.error),
                    error_type  = COALESCE(excluded.error_type, node_executions.error_type)
                """,
                (
                    run_id,
                    node_id,
                    node_type,
                    merged["status"],
                    merged["attempt"],
                    merged["started_at"],
                    merged["finished_at"],
                    merged["duration_ms"],
                    merged["output_json"],
                    merged["error"],
                    merged["error_type"],
                ),
            )
        if "status" in allowed:
            self.publish(
                run_id,
                "node",
                node_id=node_id,
                status=merged["status"],
                error_type=merged["error_type"],
            )

    def get_nodes(self, run_id: str) -> List[Dict[str, Any]]:
        with self.session() as conn:
            rows = conn.execute(
                "SELECT * FROM node_executions WHERE run_id = ? ORDER BY rowid ASC", (run_id,)
            ).fetchall()
        return [dict(row) for row in rows]

    def get_node(self, run_id: str, node_id: str) -> Optional[Dict[str, Any]]:
        with self.session() as conn:
            row = conn.execute(
                "SELECT * FROM node_executions WHERE run_id = ? AND node_id = ?", (run_id, node_id)
            ).fetchone()
        return dict(row) if row else None

    # ------------------------------------------------------------ action ledger
    def claim_action(
        self,
        *,
        run_id: str,
        node_id: str,
        action_name: str,
        idempotency_key: str,
        params: Dict[str, Any],
        compensator: Optional[str] = None,
        compensable: bool = True,
        lease_seconds: float = 60.0,
    ) -> tuple[str, Optional[Dict[str, Any]]]:
        """Claim an idempotency key with a lease.

        Returns ("claimed", row) when this caller owns the side effect:

        * the key is fresh, or
        * the previous attempt failed (status FAILED) and may be retried, or
        * the row is a stale IN_FLIGHT whose lease expired (crash recovery).

        Returns ("duplicate", row) when a live owner still holds the key.
        """
        now = utcnow()
        lease = utcnow_in(lease_seconds)
        payload = json.dumps(params or {}, ensure_ascii=False, default=str)
        with self.session() as conn:
            cursor = conn.execute(
                """
                INSERT INTO action_ledger
                    (run_id, node_id, action_name, compensator, compensable,
                     idempotency_key, params_json, status, attempt_count, committed_at,
                     updated_at, lease_expires_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, NULL, ?, ?)
                ON CONFLICT(idempotency_key) DO NOTHING
                """,
                (
                    run_id,
                    node_id,
                    action_name,
                    compensator,
                    1 if compensable else 0,
                    idempotency_key,
                    payload,
                    ActionStatus.IN_FLIGHT.value,
                    now,
                    lease,
                ),
            )
            if cursor.rowcount == 1:
                row = conn.execute(
                    "SELECT * FROM action_ledger WHERE idempotency_key = ?", (idempotency_key,)
                ).fetchone()
                return ("claimed", dict(row) if row else None)

            # atomic CAS: re-claim a FAILED row or a stale IN_FLIGHT row
            cursor = conn.execute(
                """
                UPDATE action_ledger
                   SET status = ?, attempt_count = attempt_count + 1, error = NULL,
                       updated_at = ?, lease_expires_at = ?
                 WHERE idempotency_key = ?
                   AND (status = ?
                        OR (status = ? AND (lease_expires_at IS NULL OR lease_expires_at < ?)))
                """,
                (
                    ActionStatus.IN_FLIGHT.value,
                    now,
                    lease,
                    idempotency_key,
                    ActionStatus.FAILED.value,
                    ActionStatus.IN_FLIGHT.value,
                    now,
                ),
            )
            row = conn.execute(
                "SELECT * FROM action_ledger WHERE idempotency_key = ?", (idempotency_key,)
            ).fetchone()
            if cursor.rowcount == 1:
                return ("claimed", dict(row) if row else None)
            return ("duplicate", dict(row) if row else None)

    def mark_action_committed(self, ledger_id: int, result: Dict[str, Any], attempts: int = 1) -> None:
        with self.session() as conn:
            conn.execute(
                """
                UPDATE action_ledger
                   SET status = ?, result_json = ?, attempt_count = ?, committed_at = ?,
                       updated_at = ?, lease_expires_at = NULL, error = NULL
                 WHERE ledger_id = ?
                """,
                (
                    ActionStatus.COMMITTED.value,
                    json.dumps(result or {}, ensure_ascii=False, default=str),
                    int(attempts),
                    utcnow(),
                    utcnow(),
                    int(ledger_id),
                ),
            )

    def mark_action_failed(self, ledger_id: int, error: str) -> None:
        with self.session() as conn:
            conn.execute(
                "UPDATE action_ledger SET status = ?, error = ?, updated_at = ?, "
                "lease_expires_at = NULL WHERE ledger_id = ?",
                (ActionStatus.FAILED.value, error, utcnow(), int(ledger_id)),
            )

    def set_action_attempts(self, ledger_id: int, attempts: int) -> None:
        """Write the real number of action attempts (retries + re-claims)."""
        with self.session() as conn:
            conn.execute(
                "UPDATE action_ledger SET attempt_count = ?, updated_at = ? WHERE ledger_id = ?",
                (int(attempts), utcnow(), int(ledger_id)),
            )

    def cancel_pending_approvals(self, run_id: str, reason: str = "run aborted") -> int:
        """Cancel the approvals that are still pending for a run."""
        with self.session() as conn:
            cursor = conn.execute(
                "UPDATE approvals SET status = ?, comment = ? "
                "WHERE run_id = ? AND status = ?",
                (ApprovalStatus.CANCELLED.value, reason, run_id, ApprovalStatus.PENDING.value),
            )
            count = int(cursor.rowcount)
        if count:
            self.publish(run_id, "approvals_cancelled", count=count, reason=reason)
        return count

    def get_action(self, ledger_id: int) -> Optional[Dict[str, Any]]:
        with self.session() as conn:
            row = conn.execute(
                "SELECT * FROM action_ledger WHERE ledger_id = ?", (int(ledger_id),)
            ).fetchone()
        return dict(row) if row else None

    def mark_action_compensated(self, ledger_id: int, status: str = "COMPENSATED") -> None:
        with self.session() as conn:
            conn.execute(
                "UPDATE action_ledger SET status = ?, compensated_at = ? WHERE ledger_id = ?",
                (str(status), utcnow(), int(ledger_id)),
            )

    def get_action_by_key(self, idempotency_key: str) -> Optional[Dict[str, Any]]:
        with self.session() as conn:
            row = conn.execute(
                "SELECT * FROM action_ledger WHERE idempotency_key = ?", (idempotency_key,)
            ).fetchone()
        return dict(row) if row else None

    def list_actions(self, run_id: str) -> List[Dict[str, Any]]:
        with self.session() as conn:
            rows = conn.execute(
                "SELECT * FROM action_ledger WHERE run_id = ? ORDER BY ledger_id ASC", (run_id,)
            ).fetchall()
        return [dict(row) for row in rows]

    # ---------------------------------------------------------- compensation log
    def push_compensation(
        self,
        *,
        run_id: str,
        ledger_id: int,
        node_id: str,
        action_name: str,
        compensator: Optional[str],
        compensable: bool,
        submitted_at: Optional[str] = None,
    ) -> int:
        """Push an action onto the Saga stack (insertion order == commit order)."""
        with self.session() as conn:
            cursor = conn.execute(
                """
                INSERT INTO compensation_log
                    (run_id, ledger_id, node_id, action_name, compensator, compensable, status, submitted_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    int(ledger_id),
                    node_id,
                    action_name,
                    compensator,
                    1 if compensable else 0,
                    CompensationStatus.PENDING.value,
                    submitted_at or utcnow(),
                ),
            )
            return int(cursor.lastrowid)

    def update_compensation(
        self, comp_id: int, status: str, error: Optional[str] = None, finished_at: Optional[str] = None
    ) -> None:
        with self.session() as conn:
            conn.execute(
                "UPDATE compensation_log SET status = ?, error = ?, finished_at = ? WHERE comp_id = ?",
                (str(status), error, finished_at or utcnow(), int(comp_id)),
            )

    def list_compensations(self, run_id: str) -> List[Dict[str, Any]]:
        with self.session() as conn:
            rows = conn.execute(
                "SELECT * FROM compensation_log WHERE run_id = ? ORDER BY comp_id ASC", (run_id,)
            ).fetchall()
        return [dict(row) for row in rows]

    # ---------------------------------------------------------------- approvals
    def create_approval(
        self,
        *,
        approval_id: str,
        run_id: str,
        node_id: str,
        action_name: Optional[str],
        payload: Optional[Dict[str, Any]] = None,
    ) -> str:
        with self.session() as conn:
            conn.execute(
                """
                INSERT INTO approvals
                    (approval_id, run_id, node_id, action_name, status, payload_json, requested_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    approval_id,
                    run_id,
                    node_id,
                    action_name,
                    ApprovalStatus.PENDING.value,
                    json.dumps(payload or {}, ensure_ascii=False, default=str),
                    utcnow(),
                ),
            )
        self.publish(run_id, "approval", approval_id=approval_id, node_id=node_id,
                     status=ApprovalStatus.PENDING.value)
        return approval_id

    def decide_approval(
        self, approval_id: str, decision: str, actor: str = "operator", comment: str = ""
    ) -> bool:
        """Atomically decide a pending approval.

        Returns True when this call performed the transition, False when the
        approval had already been decided (concurrent duplicate decision).
        """
        with self.session() as conn:
            cursor = conn.execute(
                """
                UPDATE approvals
                   SET status = ?, decided_at = ?, decided_by = ?, comment = ?
                 WHERE approval_id = ? AND status = ?
                """,
                (
                    str(decision),
                    utcnow(),
                    actor,
                    comment,
                    approval_id,
                    ApprovalStatus.PENDING.value,
                ),
            )
            return cursor.rowcount == 1

    def get_approval(self, approval_id: str) -> Optional[Dict[str, Any]]:
        with self.session() as conn:
            row = conn.execute("SELECT * FROM approvals WHERE approval_id = ?", (approval_id,)).fetchone()
        return dict(row) if row else None

    def latest_approval(self, run_id: str, node_id: str) -> Optional[Dict[str, Any]]:
        with self.session() as conn:
            row = conn.execute(
                """
                SELECT * FROM approvals
                 WHERE run_id = ? AND node_id = ?
                 ORDER BY requested_at DESC, rowid DESC LIMIT 1
                """,
                (run_id, node_id),
            ).fetchone()
        return dict(row) if row else None

    def list_approvals(self, run_id: str) -> List[Dict[str, Any]]:
        with self.session() as conn:
            rows = conn.execute(
                "SELECT * FROM approvals WHERE run_id = ? ORDER BY requested_at ASC, rowid ASC",
                (run_id,),
            ).fetchall()
        return [dict(row) for row in rows]
