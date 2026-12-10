"""Runtime guards for the run status machine.

The transition table in engine/state.py is not decoration: Store.update_run
rejects any status write that is not an edge of RUN_STATUS_TRANSITIONS, so an
engine bug (or a caller with a raw handle) cannot rewind a terminal run or
skip the machine's intermediate states. The only seam is the explicit
force=True flag used by crash-simulation tests.
"""
from __future__ import annotations

import pytest

from engine.errors import IllegalTransitionError
from engine.state import RunStatus, is_legal_run_transition

_WORKFLOW = {"id": "wf.transitions", "version": "1.0", "nodes": [], "edges": []}


def _create(store, run_id="run-1"):
    store.create_run(run_id, _WORKFLOW, {})
    return run_id


def test_pending_cannot_jump_straight_to_succeeded(engine):
    run_id = _create(engine.store)
    with pytest.raises(IllegalTransitionError):
        engine.store.update_run(run_id, status=RunStatus.SUCCEEDED)
    assert engine.store.get_run(run_id)["status"] == RunStatus.PENDING.value


def test_legal_lifecycle_is_accepted(engine):
    run_id = _create(engine.store)
    for status in (
        RunStatus.RUNNING,
        RunStatus.RETRYING,
        RunStatus.RUNNING,
        RunStatus.WAITING_APPROVAL,
        RunStatus.RUNNING,
        RunStatus.SUCCEEDED,
    ):
        engine.store.update_run(run_id, status=status)
    assert engine.store.get_run(run_id)["status"] == RunStatus.SUCCEEDED.value


def test_terminal_states_are_frozen(engine):
    run_id = _create(engine.store)
    engine.store.update_run(run_id, status=RunStatus.RUNNING)
    engine.store.update_run(run_id, status=RunStatus.ROLLED_BACK)
    for target in (
        RunStatus.RUNNING,
        RunStatus.RETRYING,
        RunStatus.SUCCEEDED,
        RunStatus.FAILED,
        RunStatus.COMPENSATION_FAILED,
    ):
        with pytest.raises(IllegalTransitionError):
            engine.store.update_run(run_id, status=target)


def test_self_transition_is_allowed(engine):
    run_id = _create(engine.store)
    engine.store.update_run(run_id, status=RunStatus.RUNNING)
    engine.store.update_run(run_id, status=RunStatus.RUNNING)  # re-assert, no error
    assert engine.store.get_run(run_id)["status"] == RunStatus.RUNNING.value


def test_unknown_status_value_is_rejected(engine):
    run_id = _create(engine.store)
    with pytest.raises(IllegalTransitionError):
        engine.store.update_run(run_id, status="TOTALLY_NOT_A_STATUS")


def test_force_is_the_explicit_documented_seam(engine):
    """force=True bypasses the guard - used only by crash simulation."""
    run_id = _create(engine.store)
    engine.store.update_run(run_id, status=RunStatus.RUNNING)
    engine.store.update_run(run_id, status=RunStatus.SUCCEEDED)
    with pytest.raises(IllegalTransitionError):
        engine.store.update_run(run_id, status=RunStatus.RUNNING)
    engine.store.update_run(run_id, force=True, status=RunStatus.RUNNING)
    assert engine.store.get_run(run_id)["status"] == RunStatus.RUNNING.value


def test_context_only_updates_bypass_the_guard(engine):
    run_id = _create(engine.store)
    engine.store.update_run(run_id, context_json="{}")  # no status field
    assert engine.store.get_run(run_id)["status"] == RunStatus.PENDING.value


def test_transition_table_is_closed_under_the_helper():
    assert not is_legal_run_transition(RunStatus.PENDING, RunStatus.ROLLED_BACK)
    assert not is_legal_run_transition(RunStatus.FAILED, RunStatus.RUNNING)
    assert is_legal_run_transition(RunStatus.WAITING_APPROVAL, RunStatus.RUNNING)
    # the machine must not gain silent out-edges: terminal rows are empty sets
    for terminal in (
        RunStatus.SUCCEEDED,
        RunStatus.FAILED,
        RunStatus.ROLLED_BACK,
        RunStatus.COMPENSATION_FAILED,
    ):
        assert is_legal_run_transition(terminal, terminal)
        for target in RunStatus:
            if target is not terminal:
                assert not is_legal_run_transition(terminal, target)
