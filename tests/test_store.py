"""SQLite persistence layer: WAL, schema, unique idempotency index."""
from __future__ import annotations

import sqlite3

from engine.state import ActionStatus


def test_store_uses_wal_and_a_busy_timeout(engine):
    assert engine.store.journal_mode().lower() == "wal"
    assert engine.store.busy_timeout() > 0


def test_all_tables_exist(engine):
    tables = set(engine.store.table_names())
    assert {
        "workflow_runs",
        "node_executions",
        "action_ledger",
        "compensation_log",
        "approvals",
    } <= tables


def test_idempotency_key_is_unique(engine):
    first, row = engine.store.claim_action(
        run_id="r",
        node_id="n",
        action_name="create_change_ticket",
        idempotency_key="same-key",
        params={},
    )
    assert first == "claimed"
    second, row2 = engine.store.claim_action(
        run_id="r",
        node_id="n",
        action_name="create_change_ticket",
        idempotency_key="same-key",
        params={},
    )
    assert second == "duplicate"
    assert row2["ledger_id"] == row["ledger_id"]


def test_failed_row_can_be_reclaimed_but_committed_row_cannot(engine):
    state, row = engine.store.claim_action(
        run_id="r",
        node_id="n",
        action_name="create_change_ticket",
        idempotency_key="retry-key",
        params={},
    )
    assert state == "claimed"
    engine.store.mark_action_failed(row["ledger_id"], "boom")
    state2, row2 = engine.store.claim_action(
        run_id="r",
        node_id="n",
        action_name="create_change_ticket",
        idempotency_key="retry-key",
        params={},
    )
    assert state2 == "claimed"
    assert int(row2["attempt_count"]) == 2
    engine.store.mark_action_committed(row2["ledger_id"], {"ok": True}, 2)
    state3, row3 = engine.store.claim_action(
        run_id="r",
        node_id="n",
        action_name="create_change_ticket",
        idempotency_key="retry-key",
        params={},
    )
    assert state3 == "duplicate"
    assert row3["status"] == "COMMITTED"


def test_duplicate_insert_raises_at_the_database_level(engine):
    engine.store.claim_action(
        run_id="r",
        node_id="n",
        action_name="create_change_ticket",
        idempotency_key="dup-key",
        params={},
    )
    with sqlite3.connect(engine.store.path) as conn:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO action_ledger (run_id, node_id, action_name, idempotency_key, status) "
                "VALUES ('r', 'n', 'create_change_ticket', 'dup-key', 'IN_FLIGHT')"
            )


def test_node_execution_is_upserted(engine):
    engine.store.upsert_node("r", "n1", "action_node", status="RUNNING")
    engine.store.upsert_node("r", "n1", "action_node", status="SUCCEEDED", duration_ms=12.5)
    node = engine.store.get_node("r", "n1")
    assert node["status"] == "SUCCEEDED"
    assert node["duration_ms"] == 12.5


def test_compensation_stack_keeps_insertion_order(engine):
    for index, action in enumerate(["a", "b", "c"]):
        engine.store.push_compensation(
            run_id="r",
            ledger_id=index,
            node_id=action,
            action_name=action,
            compensator=None,
            compensable=True,
        )
    rows = engine.store.list_compensations("r")
    assert [row["action_name"] for row in rows] == ["a", "b", "c"]
    assert [row["comp_id"] for row in rows] == sorted(row["comp_id"] for row in rows)


import pytest  # noqa: E402  (import kept at the bottom to mirror the fixture usage)
