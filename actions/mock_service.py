"""Local mock of the change-management backend.

Every mutating operation appends a row to the side_effect_log table, which is
what the tests use to prove that an idempotent replay did NOT produce a second
side effect.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Any, Dict, Iterator, List, Optional

from engine.errors import BusinessRuleError

_SCHEMA = """
CREATE TABLE IF NOT EXISTS change_tickets (
    ticket_id  TEXT PRIMARY KEY,
    title      TEXT NOT NULL,
    owner      TEXT,
    env        TEXT,
    status     TEXT NOT NULL,
    created_at TEXT,
    closed_at  TEXT
);
CREATE TABLE IF NOT EXISTS rollout_configs (
    service         TEXT PRIMARY KEY,
    version         TEXT,
    traffic_percent INTEGER,
    previous_version TEXT,
    previous_traffic INTEGER,
    updated_at      TEXT
);
CREATE TABLE IF NOT EXISTS releases (
    release_id TEXT PRIMARY KEY,
    service    TEXT,
    version    TEXT,
    status     TEXT,
    created_at TEXT
);
CREATE TABLE IF NOT EXISTS alerts (
    alert_id  TEXT PRIMARY KEY,
    channel   TEXT,
    message   TEXT,
    severity  TEXT,
    sent_at   TEXT
);
CREATE TABLE IF NOT EXISTS audit_summaries (
    summary_id TEXT PRIMARY KEY,
    run_id     TEXT,
    content    TEXT,
    archived_at TEXT
);
CREATE TABLE IF NOT EXISTS side_effect_log (
    effect_id  INTEGER PRIMARY KEY AUTOINCREMENT,
    action_name TEXT NOT NULL,
    target     TEXT,
    payload    TEXT,
    created_at TEXT
);
CREATE TABLE IF NOT EXISTS counters (
    name  TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
"""


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())


class MockDeployService:
    """SQLite backed mock of the release / rollout backend."""

    def __init__(self, path: str | os.PathLike) -> None:
        self.path = str(path)
        self._local = threading.local()
        parent = os.path.dirname(os.path.abspath(self.path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        with self._conn() as conn:
            conn.executescript(_SCHEMA)

    @contextmanager
    def _conn(self, write: bool = False) -> Iterator[sqlite3.Connection]:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self.path, timeout=10.0, isolation_level=None)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=10000")
            self._local.conn = conn
        if not write:
            yield conn
            return
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
        except Exception:
            conn.execute("ROLLBACK")
            raise
        else:
            conn.execute("COMMIT")

    def close(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None

    # ------------------------------------------------------------------ helpers
    def _next_id(self, conn: sqlite3.Connection, prefix: str) -> str:
        conn.execute(
            "INSERT INTO counters(name, value) VALUES (?, 1) "
            "ON CONFLICT(name) DO UPDATE SET value = value + 1",
            (prefix,),
        )
        value = conn.execute("SELECT value FROM counters WHERE name = ?", (prefix,)).fetchone()[0]
        return f"{prefix}-{value:04d}"

    def _log_effect(self, conn: sqlite3.Connection, action: str, target: str, payload: Any) -> None:
        conn.execute(
            "INSERT INTO side_effect_log(action_name, target, payload, created_at) VALUES (?, ?, ?, ?)",
            (action, target, json.dumps(payload, ensure_ascii=False, default=str), _now()),
        )

    @staticmethod
    def _token_id(prefix: str, token: str) -> str:
        """Derive a stable resource id from a client supplied idempotency token."""
        if not token:
            return ""
        digest = hashlib.sha256(token.encode("utf-8")).hexdigest()[:8].upper()
        return f"{prefix}-{digest}"

    def side_effect_count(self, action: Optional[str] = None) -> int:
        with self._conn() as conn:
            if action:
                row = conn.execute(
                    "SELECT COUNT(*) AS c FROM side_effect_log WHERE action_name = ?", (action,)
                ).fetchone()
            else:
                row = conn.execute("SELECT COUNT(*) AS c FROM side_effect_log").fetchone()
        return int(row["c"])

    def side_effects(self, action: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._conn() as conn:
            if action:
                rows = conn.execute(
                    "SELECT * FROM side_effect_log WHERE action_name = ? ORDER BY effect_id ASC",
                    (action,),
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM side_effect_log ORDER BY effect_id ASC").fetchall()
        return [dict(row) for row in rows]

    def reset(self) -> None:
        """Drop every mock object (used between test cases)."""
        with self._conn(write=True) as conn:
            for table in (
                "change_tickets",
                "rollout_configs",
                "releases",
                "alerts",
                "audit_summaries",
                "side_effect_log",
                "counters",
            ):
                conn.execute(f"DELETE FROM {table}")

    # ------------------------------------------------------------------ actions
    def create_change_ticket(
        self, title: str, owner: str = "oncall", env: str = "prod", client_token: str = ""
    ) -> Dict[str, Any]:
        with self._conn(write=True) as conn:
            ticket_id = self._token_id("CHG", client_token) or self._next_id(conn, "CHG")
            existing = conn.execute(
                "SELECT * FROM change_tickets WHERE ticket_id = ?", (ticket_id,)
            ).fetchone()
            if existing is not None:
                return {
                    "ticket_id": ticket_id,
                    "title": existing["title"],
                    "status": existing["status"],
                    "env": existing["env"],
                    "deduplicated": True,
                }
            conn.execute(
                "INSERT INTO change_tickets(ticket_id, title, owner, env, status, created_at) "
                "VALUES (?, ?, ?, ?, 'OPEN', ?)",
                (ticket_id, title, owner, env, _now()),
            )
            self._log_effect(conn, "create_change_ticket", ticket_id, {"title": title, "env": env})
        return {"ticket_id": ticket_id, "title": title, "status": "OPEN", "env": env}

    def close_change_ticket(self, ticket_id: str) -> Dict[str, Any]:
        with self._conn(write=True) as conn:
            row = conn.execute(
                "SELECT * FROM change_tickets WHERE ticket_id = ?", (ticket_id,)
            ).fetchone()
            if row is None:
                raise BusinessRuleError(f"change ticket {ticket_id} does not exist")
            conn.execute(
                "UPDATE change_tickets SET status = 'CLOSED', closed_at = ? WHERE ticket_id = ?",
                (_now(), ticket_id),
            )
            self._log_effect(conn, "close_change_ticket", ticket_id, {})
        return {"ticket_id": ticket_id, "status": "CLOSED"}

    def run_preflight_check(self, service: str = "core-api", env: str = "prod") -> Dict[str, Any]:
        checks = [
            {"name": "config_schema", "passed": True},
            {"name": "dependency_health", "passed": True},
            {"name": "rollback_plan", "passed": True},
        ]
        return {"service": service, "env": env, "checks": checks, "passed": all(c["passed"] for c in checks)}

    def update_rollout_config(
        self,
        service: str = "core-api",
        version: str = "v2",
        traffic_percent: int = 10,
        client_token: str = "",
    ) -> Dict[str, Any]:
        with self._conn(write=True) as conn:
            row = conn.execute(
                "SELECT * FROM rollout_configs WHERE service = ?", (service,)
            ).fetchone()
            if (
                row is not None
                and row["version"] == version
                and int(row["traffic_percent"]) == int(traffic_percent)
            ):
                return {
                    "service": service,
                    "version": version,
                    "traffic_percent": int(traffic_percent),
                    "previous_version": row["previous_version"],
                    "deduplicated": True,
                }
            previous_version = row["version"] if row else None
            previous_traffic = row["traffic_percent"] if row else None
            conn.execute(
                """
                INSERT INTO rollout_configs(service, version, traffic_percent, previous_version, previous_traffic, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(service) DO UPDATE SET
                    version = excluded.version,
                    traffic_percent = excluded.traffic_percent,
                    previous_version = excluded.previous_version,
                    previous_traffic = excluded.previous_traffic,
                    updated_at = excluded.updated_at
                """,
                (service, version, int(traffic_percent), previous_version, previous_traffic, _now()),
            )
            self._log_effect(
                conn,
                "update_rollout_config",
                service,
                {"version": version, "traffic_percent": traffic_percent},
            )
        return {
            "service": service,
            "version": version,
            "traffic_percent": int(traffic_percent),
            "previous_version": previous_version,
        }

    def revert_rollout_config(self, service: str = "core-api") -> Dict[str, Any]:
        with self._conn(write=True) as conn:
            row = conn.execute(
                "SELECT * FROM rollout_configs WHERE service = ?", (service,)
            ).fetchone()
            if row is None:
                raise BusinessRuleError(f"no rollout configuration for service {service}")
            restored_version = row["previous_version"] or row["version"]
            restored_traffic = row["previous_traffic"] if row["previous_traffic"] is not None else 0
            conn.execute(
                """
                UPDATE rollout_configs
                   SET version = ?, traffic_percent = ?, previous_version = NULL, previous_traffic = NULL, updated_at = ?
                 WHERE service = ?
                """,
                (restored_version, restored_traffic, _now(), service),
            )
            self._log_effect(
                conn, "revert_rollout_config", service, {"version": restored_version}
            )
        return {
            "service": service,
            "version": restored_version,
            "traffic_percent": int(restored_traffic),
            "reverted": True,
        }

    def trigger_release_webhook(
        self, service: str = "core-api", version: str = "v2", client_token: str = ""
    ) -> Dict[str, Any]:
        with self._conn(write=True) as conn:
            release_id = self._token_id("REL", client_token) or self._next_id(conn, "REL")
            existing = conn.execute(
                "SELECT * FROM releases WHERE release_id = ?", (release_id,)
            ).fetchone()
            if existing is not None:
                return {
                    "release_id": release_id,
                    "service": existing["service"],
                    "version": existing["version"],
                    "status": existing["status"],
                    "deduplicated": True,
                }
            conn.execute(
                "INSERT INTO releases(release_id, service, version, status, created_at) VALUES (?, ?, ?, 'RELEASED', ?)",
                (release_id, service, version, _now()),
            )
            self._log_effect(conn, "trigger_release_webhook", release_id, {"version": version})
        return {"release_id": release_id, "service": service, "version": version, "status": "RELEASED"}

    def trigger_rollback_webhook(
        self, service: str = "core-api", version: str = "v2", client_token: str = ""
    ) -> Dict[str, Any]:
        with self._conn(write=True) as conn:
            release_id = self._token_id("RBK", client_token) or self._next_id(conn, "REL")
            existing = conn.execute(
                "SELECT * FROM releases WHERE release_id = ?", (release_id,)
            ).fetchone()
            if existing is not None:
                return {
                    "release_id": release_id,
                    "service": existing["service"],
                    "version": existing["version"],
                    "status": existing["status"],
                    "deduplicated": True,
                }
            conn.execute(
                "INSERT INTO releases(release_id, service, version, status, created_at) VALUES (?, ?, ?, 'ROLLED_BACK', ?)",
                (release_id, service, version, _now()),
            )
            self._log_effect(conn, "trigger_rollback_webhook", release_id, {"version": version})
        return {
            "release_id": release_id,
            "service": service,
            "version": version,
            "status": "ROLLED_BACK",
        }

    def send_oncall_alert(
        self,
        message: str = "release issue",
        channel: str = "oncall",
        severity: str = "sev2",
        client_token: str = "",
    ) -> Dict[str, Any]:
        with self._conn(write=True) as conn:
            alert_id = self._token_id("ALT", client_token) or self._next_id(conn, "ALT")
            existing = conn.execute(
                "SELECT * FROM alerts WHERE alert_id = ?", (alert_id,)
            ).fetchone()
            if existing is not None:
                return {
                    "alert_id": alert_id,
                    "channel": existing["channel"],
                    "severity": existing["severity"],
                    "sent": True,
                    "deduplicated": True,
                }
            conn.execute(
                "INSERT INTO alerts(alert_id, channel, message, severity, sent_at) VALUES (?, ?, ?, ?, ?)",
                (alert_id, channel, message, severity, _now()),
            )
            self._log_effect(conn, "send_oncall_alert", alert_id, {"severity": severity})
        return {"alert_id": alert_id, "channel": channel, "severity": severity, "sent": True}

    def archive_audit_summary(
        self, run_id: str = "", content: str = "", client_token: str = ""
    ) -> Dict[str, Any]:
        with self._conn(write=True) as conn:
            summary_id = self._token_id("AUD", client_token) or self._next_id(conn, "AUD")
            existing = conn.execute(
                "SELECT * FROM audit_summaries WHERE summary_id = ?", (summary_id,)
            ).fetchone()
            if existing is not None:
                return {
                    "summary_id": summary_id,
                    "archived": True,
                    "run_id": existing["run_id"],
                    "deduplicated": True,
                }
            conn.execute(
                "INSERT INTO audit_summaries(summary_id, run_id, content, archived_at) VALUES (?, ?, ?, ?)",
                (summary_id, run_id, content, _now()),
            )
            self._log_effect(conn, "archive_audit_summary", summary_id, {"run_id": run_id})
        return {"summary_id": summary_id, "archived": True, "run_id": run_id}
