"""The FlowForge orchestrator.

Responsibilities:

* static validation before a run starts (cycles, orphans, unknown actions)
* ready-layer scheduling: every node whose dependencies are satisfied runs
  concurrently inside one asyncio.gather batch
* conditional routing driven by the declarative edge conditions
* node execution for the five node types
* the four guardrails: idempotency, retry + circuit breaker, Saga
  compensation and human approval
* resume: a resumed run skips finished nodes and never replays a committed
  side effect
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from actions.faults import FaultInjector
from actions.registry import ActionRegistry
from engine.dag import Dag, build_dag, validate_workflow
from engine.budget import clip_for_budget
from engine.dsl import Node, NodeType, Workflow, load_workflow
from engine.events import EventHub
from engine.errors import (
    ActionNotFound,
    ActionTimeoutError,
    ApprovalNotFoundError,
    ApprovalRejected,
    InvalidRunStateError,
    SchemaValidationError,
)
from engine.expr import ExpressionError, evaluate_condition, is_else_condition
from engine.state import TERMINAL_RUN_STATUSES, ApprovalStatus, NodeStatus, RunStatus
from engine.store import Store, utcnow
from guards.approval import ApprovalManager
from guards.idempotency import IdempotencyGuard
from guards.retry import CircuitBreaker, CircuitBreakerConfig, RetryPolicy, execute_with_retry
from guards.saga import SagaManager
from llm.base import LLMProvider
from llm.mock import DeterministicMockProvider
from llm.schemas import WorkerActionSpec

_TEMPLATE_RE = re.compile(r"^\s*\{\{\s*([^}]+?)\s*\}\}\s*$")
# a template embedded in a larger string, e.g. "change for {{ w1.params.service }}"
_INLINE_TEMPLATE_RE = re.compile(r"\{\{\s*([^}]+?)\s*\}\}")


@dataclass
class NodeOutcome:
    node_id: str
    node_type: str
    status: NodeStatus
    output: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    error_type: Optional[str] = None
    duration_ms: float = 0.0
    paused: bool = False
    attempts: int = 1


@dataclass
class RunResult:
    run_id: str
    workflow_id: str
    status: RunStatus
    nodes: List[Dict[str, Any]] = field(default_factory=list)
    timeline: List[Dict[str, Any]] = field(default_factory=list)
    compensations: List[Dict[str, Any]] = field(default_factory=list)
    actions: List[Dict[str, Any]] = field(default_factory=list)
    approvals: List[Dict[str, Any]] = field(default_factory=list)
    interventions: List[Dict[str, Any]] = field(default_factory=list)
    error: Optional[str] = None
    context: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "workflow_id": self.workflow_id,
            "status": self.status.value,
            "nodes": self.nodes,
            "timeline": self.timeline,
            "compensations": self.compensations,
            "actions": self.actions,
            "approvals": self.approvals,
            "interventions": self.interventions,
            "error": self.error,
        }


def _cfg(node: Node, key: str, default: Any = None) -> Any:
    """Read a node config value (declared field or extra key)."""
    config = node.config
    if hasattr(config, key):
        value = getattr(config, key)
        if value is not None:
            return value
    extra = getattr(config, "model_extra", None) or {}
    if key in extra and extra[key] is not None:
        return extra[key]
    return default


class WorkflowRunner:
    def __init__(
        self,
        store: Store,
        registry: ActionRegistry,
        provider: Optional[LLMProvider] = None,
        *,
        retry_policy: Optional[RetryPolicy] = None,
        breaker_config: Optional[CircuitBreakerConfig] = None,
        idempotency_wait: float = 20.0,
    ) -> None:
        self.store = store
        self.registry = registry
        self.provider = provider or DeterministicMockProvider()
        self.retry_policy = retry_policy or RetryPolicy()
        self.breaker_config = breaker_config or CircuitBreakerConfig()
        self.idempotency = IdempotencyGuard(store, wait_timeout=idempotency_wait)
        self.saga = SagaManager(store, registry)
        self.approvals = ApprovalManager(store)
        #: every persisted state change reaches this hub via Store.publish
        self.events = EventHub()
        store.events = self.events
        #: character budget for everything handed toward the LLM layer
        #: (prompt payload + provider context); 0 disables the clipper.
        self.ctx_budget_chars = int(os.getenv("FLOWFORGE_CTX_BUDGET_CHARS", "6000"))
        #: seam for the negative-control ablation (eval/ablation.py): when
        #: False, _drive re-executes already-settled nodes on resume, exposing
        #: what the ledger and client-token dedup would otherwise absorb.
        self.replay_protection = True
        self._run_locks: Dict[str, asyncio.Lock] = {}

    def _run_lock(self, run_id: str) -> asyncio.Lock:
        """One mutex per run so two resumes can never drive the same run."""
        lock = self._run_locks.get(run_id)
        if lock is None:
            lock = asyncio.Lock()
            self._run_locks[run_id] = lock
        return lock

    # ------------------------------------------------------------------ public
    async def start(
        self,
        workflow: Any,
        inputs: Optional[Dict[str, Any]] = None,
        *,
        run_id: Optional[str] = None,
        injector: Optional[FaultInjector] = None,
    ) -> RunResult:
        workflow = workflow if isinstance(workflow, Workflow) else load_workflow(workflow)
        dag = validate_workflow(workflow, self.registry)
        run_id = run_id or uuid.uuid4().hex
        injector = injector if injector is not None else self.registry.injector
        self._register_node_faults(workflow, injector)
        context: Dict[str, Any] = {
            "inputs": self._resolve_inputs(workflow, inputs),
            "nodes": {},
            "timeline": [],
            "faults": injector.pending(),
            "__injector__": injector,
        }
        self.store.create_run(run_id, workflow, context["inputs"])
        self.store.update_run(run_id, status=RunStatus.RUNNING, started_at=utcnow())
        self._timeline(context, "run.started", None, f"run {run_id} started ({workflow.id})")
        return await self._drive(run_id, workflow, dag, context, injector)

    async def resume(self, run_id: str) -> RunResult:
        async with self._run_lock(run_id):
            return await self._resume_locked(run_id)

    async def _resume_locked(self, run_id: str) -> RunResult:
        row = self.store.get_run(run_id)
        if row is None:
            raise KeyError(f"unknown run {run_id}")
        current = RunStatus(row["status"])
        if current in TERMINAL_RUN_STATUSES:
            raise InvalidRunStateError(
                f"run {run_id} is already {current.value}; a terminal run cannot be resumed"
            )
        workflow = load_workflow(json.loads(row["workflow_json"]))
        dag = validate_workflow(workflow, self.registry)
        context = json.loads(row.get("context_json") or "{}")
        context.setdefault("inputs", json.loads(row.get("inputs_json") or "{}"))
        context.setdefault("nodes", {})
        context.setdefault("timeline", [])
        injector = FaultInjector.from_config(context.get("faults") or [])
        context["__injector__"] = injector
        self.store.update_run(run_id, status=RunStatus.RUNNING, error=None)
        self._timeline(context, "run.resumed", None, f"run {run_id} resumed")
        return await self._drive(run_id, workflow, dag, context, injector, resume=True)

    async def decide_approval(
        self,
        run_id: str,
        approval_id: str,
        decision: str,
        actor: str = "operator",
        comment: str = "",
    ) -> RunResult:
        record = self.approvals.get(approval_id)
        if record is None:
            raise ApprovalNotFoundError(f"unknown approval {approval_id}")
        if record.run_id != run_id:
            # an approval may never be used to drive a different run
            raise ApprovalNotFoundError(
                f"approval {approval_id} belongs to run {record.run_id}, not to {run_id}"
            )
        async with self._run_lock(run_id):
            record = self.approvals.decide(approval_id, decision, actor=actor, comment=comment)
            row = self.store.get_run(run_id)
            context = json.loads((row or {}).get("context_json") or "{}")
            context.setdefault("timeline", [])
            self._timeline(
                context,
                f"approval.{record.status.lower()}",
                record.node_id,
                f"{record.status} by {actor}: {comment or '-'}",
            )
            self.store.update_run(
                run_id, context_json=json.dumps(context, ensure_ascii=False, default=str)
            )
            return await self._resume_locked(run_id)

    def result(self, run_id: str) -> RunResult:
        return self._collect_result(run_id)

    # ------------------------------------------------------------------- drive
    async def _drive(
        self,
        run_id: str,
        workflow: Workflow,
        dag: Dag,
        context: Dict[str, Any],
        injector: FaultInjector,
        *,
        resume: bool = False,
    ) -> RunResult:
        node_states = {row["node_id"]: row for row in self.store.get_nodes(run_id)}
        settled = (
            (NodeStatus.SUCCEEDED.value, NodeStatus.SKIPPED.value)
            if self.replay_protection
            else ()
        )
        pending = [
            node.id
            for node in workflow.nodes
            if node_states.get(node.id, {}).get("status") not in settled
        ]
        breakers: Dict[str, CircuitBreaker] = {}
        failure: Optional[NodeOutcome] = None
        paused = False

        while pending and not paused:
            # --- resolve nodes that were suspended on an approval gate
            unresolved: List[str] = []
            for node_id in list(pending):
                state = node_states.get(node_id, {})
                if state.get("status") != NodeStatus.WAITING_APPROVAL.value:
                    unresolved.append(node_id)
                    continue
                verdict, outcome = self._resolve_approval_node(
                    run_id, workflow, dag, node_id, node_states, context
                )
                if verdict == "pending":
                    paused = True
                elif verdict == "reschedule":
                    unresolved.append(node_id)
                elif verdict == "rejected" and failure is None:
                    failure = outcome
            pending = unresolved
            if paused or failure is not None:
                break

            # --- compute the next ready layer
            ready: List[str] = []
            skipped: List[Tuple[str, str]] = []
            for node_id in pending:
                deps = dag.deps(node_id)
                dep_status = {
                    dep: node_states.get(dep, {}).get("status", NodeStatus.PENDING.value)
                    for dep in deps
                }
                if any(
                    status
                    in (NodeStatus.FAILED.value, NodeStatus.SKIPPED.value, NodeStatus.COMPENSATION_FAILED.value)
                    for status in dep_status.values()
                ):
                    skipped.append((node_id, "upstream dependency did not succeed"))
                    continue
                if not all(status == NodeStatus.SUCCEEDED.value for status in dep_status.values()):
                    continue
                node = dag.nodes[node_id]
                if not self._route_enabled(dag, node_id, context, workflow):
                    skipped.append((node_id, "conditional route not taken"))
                    continue
                if node.when and not self._evaluate(node.when, context, workflow):
                    skipped.append((node_id, "node condition evaluated to false"))
                    continue
                ready.append(node_id)

            for node_id, reason in skipped:
                node = dag.nodes[node_id]
                self._mark_node(run_id, node_id, node, NodeStatus.SKIPPED, error=reason)
                node_states[node_id] = {"status": NodeStatus.SKIPPED.value}
                self._timeline(context, "node.skipped", node_id, reason)
                if node_id in pending:
                    pending.remove(node_id)

            if not ready:
                for node_id in list(pending):
                    node = dag.nodes[node_id]
                    self._mark_node(run_id, node_id, node, NodeStatus.SKIPPED, error="no runnable dependency remains")
                    node_states[node_id] = {"status": NodeStatus.SKIPPED.value}
                    self._timeline(context, "node.skipped", node_id, "no runnable dependency remains")
                    pending.remove(node_id)
                break

            outcomes = await asyncio.gather(
                *[
                    self._run_node(run_id, workflow, dag.nodes[node_id], context, injector, node_states, breakers)
                    for node_id in ready
                ]
            )
            for outcome in outcomes:
                node_states[outcome.node_id] = {"status": outcome.status.value}
                if outcome.node_id in pending:
                    pending.remove(outcome.node_id)
                if outcome.status is NodeStatus.FAILED and failure is None:
                    failure = outcome
                if outcome.paused:
                    paused = True
            context["faults"] = injector.pending()
            self.store.update_run(
                run_id, context_json=json.dumps(context, ensure_ascii=False, default=str)
            )
            if failure is not None:
                break

        interventions: List[Dict[str, Any]] = []
        if failure is not None:
            # a failure in the wave always wins over a sibling waiting for approval
            status, error, interventions = await self._abort(run_id, context, failure)
        elif paused:
            status = RunStatus.WAITING_APPROVAL
            error = None
            self._timeline(context, "run.waiting_approval", None, "run suspended on a human approval gate")
        else:
            status = RunStatus.SUCCEEDED
            error = None
            self._timeline(context, "run.succeeded", None, "all nodes completed")

        context["faults"] = injector.pending()
        self.store.update_run(
            run_id,
            status=status,
            error=error,
            context_json=json.dumps(context, ensure_ascii=False, default=str),
            finished_at=utcnow() if status is not RunStatus.WAITING_APPROVAL else None,
        )
        result = self._collect_result(run_id)
        result.interventions = interventions
        result.context = context
        return result

    # -------------------------------------------------------------------- abort
    async def _abort(
        self, run_id: str, context: Dict[str, Any], failure: NodeOutcome
    ) -> Tuple[RunStatus, str, List[Dict[str, Any]]]:
        """Mark the remaining nodes skipped and compensate the committed effects."""
        for row in self.store.get_nodes(run_id):
            if row.get("status") in (
                NodeStatus.PENDING.value,
                NodeStatus.RUNNING.value,
                NodeStatus.WAITING_APPROVAL.value,
            ):
                self.store.upsert_node(
                    run_id,
                    row["node_id"],
                    row["node_type"],
                    status=NodeStatus.SKIPPED,
                    error="run aborted",
                    finished_at=utcnow(),
                )
        cancelled = self.store.cancel_pending_approvals(run_id, reason="run aborted")
        if cancelled:
            self._timeline(
                context,
                "approval.cancelled",
                None,
                f"{cancelled} pending approval(s) cancelled because the run was aborted",
            )
        self._timeline(context, "run.aborting", failure.node_id, f"aborting run: {failure.error}")
        outcome = await self.saga.compensate(
            run_id, injector=context.get("__injector__"), context=context
        )
        # persist the manual intervention list so it survives the run
        context["interventions"] = outcome.interventions
        if not outcome.succeeded:
            status = RunStatus.COMPENSATION_FAILED
            reason = (
                f"{len(outcome.interventions)} compensation step(s) require manual intervention"
            )
        elif outcome.compensated_count > 0:
            status = RunStatus.ROLLED_BACK
            reason = f"rolled back {outcome.compensated_count} committed side effect(s)"
        else:
            status = RunStatus.FAILED
            reason = failure.error or "run failed"
        self._timeline(context, f"run.{status.value.lower()}", failure.node_id, reason)
        return status, reason, outcome.interventions

    # ---------------------------------------------------------------- approvals
    def _resolve_approval_node(
        self,
        run_id: str,
        workflow: Workflow,
        dag: Dag,
        node_id: str,
        node_states: Dict[str, Dict[str, Any]],
        context: Dict[str, Any],
    ) -> Tuple[str, Optional[NodeOutcome]]:
        node = dag.nodes[node_id]
        approval = self.approvals.latest_for_node(run_id, node_id)
        if approval is None or approval.status == ApprovalStatus.PENDING.value:
            return "pending", None
        if approval.status == ApprovalStatus.APPROVED.value:
            if node.type is NodeType.ACTION_NODE:
                # the action itself still has to run, now that it is approved
                return "reschedule", None
            output = {
                "decision": "APPROVED",
                "approval_id": approval.approval_id,
                "decided_by": approval.decided_by,
                "comment": approval.comment,
            }
            self._mark_node(run_id, node_id, node, NodeStatus.SUCCEEDED, output=output)
            node_states[node_id] = {"status": NodeStatus.SUCCEEDED.value}
            context.setdefault("nodes", {})[node_id] = output
            self._timeline(context, "approval.approved", node_id, f"approved by {approval.decided_by}")
            return "done", None
        output = {
            "decision": "REJECTED",
            "approval_id": approval.approval_id,
            "decided_by": approval.decided_by,
            "comment": approval.comment,
        }
        self._mark_node(
            run_id, node_id, node, NodeStatus.FAILED, output=output, error="approval rejected"
        )
        node_states[node_id] = {"status": NodeStatus.FAILED.value}
        self._timeline(context, "approval.rejected", node_id, f"rejected by {approval.decided_by}")
        outcome = NodeOutcome(
            node_id=node_id,
            node_type=node.type.value,
            status=NodeStatus.FAILED,
            output=output,
            error="approval rejected",
            error_type="ApprovalRejected",
        )
        return "rejected", outcome

    # -------------------------------------------------------------- node runner
    async def _run_node(
        self,
        run_id: str,
        workflow: Workflow,
        node: Node,
        context: Dict[str, Any],
        injector: FaultInjector,
        node_states: Dict[str, Dict[str, Any]],
        breakers: Dict[str, CircuitBreaker],
    ) -> NodeOutcome:
        started = time.perf_counter()
        previous = self.store.get_node(run_id, node.id)
        attempt = (int(previous.get("attempt") or 0) + 1) if previous else 1
        self.store.upsert_node(
            run_id,
            node.id,
            node.type.value,
            status=NodeStatus.RUNNING,
            started_at=utcnow(),
            attempt=attempt,
        )
        self._timeline(context, "node.started", node.id, f"{node.type.value} started")
        output: Optional[Dict[str, Any]] = None
        try:
            if node.type is NodeType.PLANNER_AGENT:
                output = await self._run_planner(run_id, workflow, node, context)
            elif node.type is NodeType.WORKER_AGENT:
                output = await self._run_worker(run_id, workflow, node, context)
            elif node.type is NodeType.CRITIC_AGENT:
                output = await self._run_critic(run_id, workflow, node, context)
            elif node.type is NodeType.ACTION_NODE:
                output, paused = await self._run_action(
                    run_id, workflow, node, context, injector, breakers
                )
                if paused:
                    duration = (time.perf_counter() - started) * 1000.0
                    self.store.upsert_node(
                        run_id,
                        node.id,
                        node.type.value,
                        status=NodeStatus.WAITING_APPROVAL,
                        finished_at=utcnow(),
                        duration_ms=duration,
                    )
                    self._timeline(
                        context, "node.waiting_approval", node.id, "high risk action needs a human decision"
                    )
                    return NodeOutcome(
                        node_id=node.id,
                        node_type=node.type.value,
                        status=NodeStatus.WAITING_APPROVAL,
                        output=output,
                        paused=True,
                        duration_ms=duration,
                    )
            elif node.type is NodeType.APPROVAL_GATE:
                return self._run_approval_gate(run_id, node, context, started)
        except Exception as exc:  # noqa: BLE001 - every node failure is captured
            duration = (time.perf_counter() - started) * 1000.0
            self.store.upsert_node(
                run_id,
                node.id,
                node.type.value,
                status=NodeStatus.FAILED,
                finished_at=utcnow(),
                duration_ms=duration,
                error=str(exc),
                error_type=type(exc).__name__,
            )
            self._timeline(context, "node.failed", node.id, f"{type(exc).__name__}: {exc}")
            return NodeOutcome(
                node_id=node.id,
                node_type=node.type.value,
                status=NodeStatus.FAILED,
                error=str(exc),
                error_type=type(exc).__name__,
                duration_ms=duration,
            )

        duration = (time.perf_counter() - started) * 1000.0
        self.store.upsert_node(
            run_id,
            node.id,
            node.type.value,
            status=NodeStatus.SUCCEEDED,
            finished_at=utcnow(),
            duration_ms=duration,
            output_json=json.dumps(output, ensure_ascii=False, default=str),
        )
        context.setdefault("nodes", {})[node.id] = output
        self._timeline(context, "node.succeeded", node.id, f"{node.type.value} succeeded")
        return NodeOutcome(
            node_id=node.id,
            node_type=node.type.value,
            status=NodeStatus.SUCCEEDED,
            output=output,
            duration_ms=duration,
        )

    # ----------------------------------------------------------------- LLM nodes
    def _run_approval_gate(
        self, run_id: str, node: Node, context: Dict[str, Any], started: float
    ) -> NodeOutcome:
        """Park the run on an explicit human gate.

        Extracted so the negative-control ablation can stub the gate without
        reaching into this method's internals.
        """
        approval = self.approvals.request(
            run_id=run_id,
            node_id=node.id,
            action_name=node.config.action,
            payload={
                "reason": node.description or "human gate",
                "params": node.config.params,
            },
        )
        context.setdefault("approvals", {})[node.id] = approval.approval_id
        duration = (time.perf_counter() - started) * 1000.0
        self.store.upsert_node(
            run_id,
            node.id,
            node.type.value,
            status=NodeStatus.WAITING_APPROVAL,
            finished_at=utcnow(),
            duration_ms=duration,
            output_json=json.dumps({"approval_id": approval.approval_id}),
        )
        self._timeline(
            context, "approval.requested", node.id, f"approval {approval.approval_id} requested"
        )
        return NodeOutcome(
            node_id=node.id,
            node_type=node.type.value,
            status=NodeStatus.WAITING_APPROVAL,
            output={"approval_id": approval.approval_id},
            paused=True,
            duration_ms=duration,
        )

    def _budgeted(
        self, context: Dict[str, Any], node_id: str, key: str, value: Any
    ) -> Any:
        """Clip a context payload toward the budget; log the clip as an event."""
        clipped, was_clipped = clip_for_budget(value, self.ctx_budget_chars)
        if was_clipped:
            self._timeline(
                context,
                "context.clipped",
                node_id,
                f"prompt payload {key!r} exceeded the "
                f"{self.ctx_budget_chars}-char context budget and was clipped",
            )
        return clipped

    async def _run_planner(
        self, run_id: str, workflow: Workflow, node: Node, context: Dict[str, Any]
    ) -> Dict[str, Any]:
        prompt = self._build_prompt(node, workflow, context, "planner")
        llm_context = {
            "node_id": node.id,
            "injector": context.get("__injector__"),
            "goal": node.config.prompt or workflow.name or workflow.id,
            "plan_steps": _cfg(node, "plan_steps", []) or [],
            "risk_level": _cfg(node, "risk_level", "low"),
            "inputs": self._budgeted(context, node.id, "inputs", context.get("inputs", {})),
            "workflow": workflow.id,
        }
        result = await self.provider.complete(
            prompt, role="planner", schema="planner_plan", context=llm_context
        )
        payload = result.value.model_dump()
        payload["_llm"] = self._telemetry(result)
        return payload

    async def _run_worker(
        self, run_id: str, workflow: Workflow, node: Node, context: Dict[str, Any]
    ) -> Dict[str, Any]:
        target = node.config.target_action or node.config.action
        allowed = self.registry.invokable_names()
        prompt = self._build_prompt(node, workflow, context, "worker")
        llm_context = {
            "node_id": node.id,
            "injector": context.get("__injector__"),
            "target_action": target,
            "allowed_actions": allowed,
            "params": self._budgeted(
                context, node.id, "params", self._resolve_params(node, context, workflow)
            ),
            "preconditions": _cfg(node, "preconditions", []) or [],
        }
        result = await self.provider.complete(
            prompt, role="worker", schema="worker_action_spec", context=llm_context
        )
        spec: WorkerActionSpec = result.value
        repaired = False
        if not self.registry.has(spec.action_name) or not self.registry.get(spec.action_name).invocable:
            # hallucinated action name -> ask the backend for a valid one
            repair_context = dict(llm_context)
            repair_context["target_action"] = target or (allowed[0] if allowed else "")
            raw = await self.provider.repair(
                spec.model_dump_json(),
                f"action {spec.action_name!r} is not a registered action",
                role="worker",
                schema="worker_action_spec",
                context=repair_context,
            )
            candidate = self.provider.validate(
                raw.text, WorkerActionSpec, role="worker", schema="worker_action_spec"
            )
            if not self.registry.has(candidate.action_name) or not self.registry.get(candidate.action_name).invocable:
                raise SchemaValidationError(
                    f"worker hallucinated an unregistered action: {candidate.action_name!r}"
                )
            spec = candidate
            repaired = True
        spec, params_repaired = await self._ensure_required_params(spec, llm_context)
        repaired = repaired or params_repaired
        payload = spec.model_dump()
        payload["repaired"] = repaired
        payload["_llm"] = self._telemetry(result)
        return payload

    async def _ensure_required_params(
        self, spec: WorkerActionSpec, llm_context: Dict[str, Any]
    ) -> Tuple[WorkerActionSpec, bool]:
        """The worker answer must satisfy the parameter contract of its action.

        A real model often answers with an empty or differently shaped `params`
        object, which silently turns every downstream {{ node.params.key }}
        template into an empty string. The contract is enforced here instead:
        a missing required key triggers one repair round, and a second miss is
        a hard schema failure.

        The contract that matters is the one of the action the *workflow*
        expects for this node - the prompt was built from `target_action` and
        the downstream action node invokes that same action. A model that
        answers with a different (but registered) action name must still be
        held to the expected contract, otherwise the repair would validate the
        parameters against an action nobody in this workflow calls.
        """
        expected_action = llm_context.get("target_action") or spec.action_name
        contract_name = (
            expected_action if self.registry.has(expected_action) else spec.action_name
        )
        if not self.registry.has(contract_name):
            return spec, False
        action_spec = self.registry.get(contract_name)
        if not action_spec.required_params:
            return spec, False
        missing = [key for key in action_spec.required_params if key not in (spec.params or {})]
        if not missing:
            return spec, False

        repair_context = dict(llm_context)
        repair_context["target_action"] = contract_name
        raw = await self.provider.repair(
            spec.model_dump_json(),
            f"params is missing the required key(s) {missing} of action {contract_name!r}",
            role="worker",
            schema="worker_action_spec",
            context=repair_context,
        )
        candidate = self.provider.validate(
            raw.text, WorkerActionSpec, role="worker", schema="worker_action_spec"
        )
        still = [
            key for key in action_spec.required_params if key not in (candidate.params or {})
        ]
        if still:
            raise SchemaValidationError(
                f"worker did not provide the required params {still} of action "
                f"{contract_name!r}"
            )
        return candidate, True

    async def _run_critic(
        self, run_id: str, workflow: Workflow, node: Node, context: Dict[str, Any]
    ) -> Dict[str, Any]:
        prompt = self._build_prompt(node, workflow, context, "critic")
        llm_context = {
            "node_id": node.id,
            "injector": context.get("__injector__"),
            "score": _cfg(node, "score", None),
            "approved": _cfg(node, "approved", None),
            "risks": _cfg(node, "risks", None),
            "reasoning": _cfg(node, "reasoning", None),
            "required_followups": _cfg(node, "required_followups", None),
            "inputs": self._budgeted(context, node.id, "inputs", context.get("inputs", {})),
            "upstream": self._budgeted(
                context, node.id, "upstream", context.get("nodes", {})
            ),
        }
        result = await self.provider.complete(
            prompt, role="critic", schema="critic_review", context=llm_context
        )
        payload = result.value.model_dump()
        payload["_llm"] = self._telemetry(result)
        return payload

    def _telemetry(self, result: Any) -> Dict[str, Any]:
        return {
            "provider": result.provider,
            "attempts": result.attempts,
            "repaired": result.repaired,
            "tokens": result.usage.total_tokens,
            "latency_ms": round(result.latency_ms, 2),
        }

    @staticmethod
    def _approval_required(node: Node, spec: Any) -> bool:
        """One single rule for "does this action need a human decision".

        `node.config.approval_required` and `node.config.high_risk` are two
        spellings of the same switch, so they must never disagree silently:
        the explicit `approval_required` wins, then an explicit `high_risk`,
        and only when the node says nothing does the registry declaration
        (`spec.high_risk`) decide.
        """
        # `model_fields_set` only contains the keys the author actually wrote,
        # so a declared default (`high_risk: bool = False`) is not mistaken for
        # an explicit decision.
        explicit = set(getattr(node.config, "model_fields_set", ()) or ())
        if "approval_required" in explicit:
            return bool(_cfg(node, "approval_required", False))
        if "high_risk" in explicit:
            return bool(_cfg(node, "high_risk", False))
        return bool(spec.high_risk)

    # -------------------------------------------------------------- action node
    async def _run_action(
        self,
        run_id: str,
        workflow: Workflow,
        node: Node,
        context: Dict[str, Any],
        injector: FaultInjector,
        breakers: Dict[str, CircuitBreaker],
    ) -> Tuple[Optional[Dict[str, Any]], bool]:
        action_name = node.config.action
        spec = self.registry.get(action_name)
        if not spec.invocable:
            raise ActionNotFound(
                f"action {action_name!r} is a compensation-only action and cannot be invoked directly"
            )
        params = self._resolve_params(node, context, workflow)
        key = IdempotencyGuard.build_key(run_id, node.id, action_name, params)

        approval = self.approvals.latest_for_node(run_id, node.id)
        approval_required = self._approval_required(node, spec)
        if approval_required:
            if approval is None or approval.status == ApprovalStatus.PENDING.value:
                if approval is None:
                    approval = self.approvals.request(
                        run_id=run_id,
                        node_id=node.id,
                        action_name=action_name,
                        payload={"params": params, "reason": node.description or "high risk action"},
                    )
                context.setdefault("approvals", {})[node.id] = approval.approval_id
                return {"approval_id": approval.approval_id, "awaiting": action_name}, True
            if approval.status == ApprovalStatus.REJECTED.value:
                raise ApprovalRejected(
                    f"action {action_name} was rejected by {approval.decided_by}"
                )

        breaker = breakers.setdefault(action_name, CircuitBreaker(self.breaker_config))
        retry_counter = {"count": 0}
        node_max_attempts = _cfg(node, "max_attempts", None)
        node_timeout_s = _cfg(node, "timeout_s", None)
        max_attempts = (
            max(1, int(node_max_attempts)) if node_max_attempts is not None else spec.max_attempts
        )
        timeout_s = (
            float(node_timeout_s) if node_timeout_s is not None else float(spec.timeout_s)
        )
        policy = RetryPolicy(
            max_attempts=max_attempts,
            base_delay=self.retry_policy.base_delay,
            multiplier=self.retry_policy.multiplier,
            max_delay=self.retry_policy.max_delay,
            jitter=self.retry_policy.jitter,
        )

        async def _invoke() -> Dict[str, Any]:
            async def attempt(attempt_no: int) -> Dict[str, Any]:
                ctx = self.registry.make_context(
                    run_id=run_id,
                    node_id=node.id,
                    action=action_name,
                    params=params,
                    injector=injector,
                    attempt=attempt_no,
                    idempotency_key=key,
                )
                if timeout_s > 0:
                    try:
                        return await asyncio.wait_for(spec.handler(ctx), timeout=timeout_s)
                    except asyncio.TimeoutError as exc:
                        # a hung action is a transient failure, so it stays retryable
                        raise ActionTimeoutError(
                            f"action {action_name} timed out after {timeout_s}s",
                            action=action_name,
                        ) from exc
                return await spec.handler(ctx)

            async def on_retry(attempt_no: int, exc: BaseException, delay: float) -> None:
                retry_counter["count"] += 1
                self.store.update_run(run_id, status=RunStatus.RETRYING)
                self._timeline(
                    context,
                    "action.retry",
                    node.id,
                    f"{action_name} attempt {attempt_no} failed ({type(exc).__name__}), retry in {delay:.2f}s",
                )

            return await execute_with_retry(
                attempt, policy=policy, breaker=breaker, key=action_name, on_retry=on_retry
            )

        async def on_commit(ledger_id: int, result: Dict[str, Any]) -> None:
            if spec.side_effecting:
                self.saga.register(
                    run_id=run_id,
                    node_id=node.id,
                    action_name=action_name,
                    compensator=spec.compensator,
                    compensable=spec.compensable,
                    ledger_id=ledger_id,
                )
                self._timeline(
                    context, "action.committed", node.id, f"{action_name} committed (ledger {ledger_id})"
                )

        outcome = await self.idempotency.run(
            run_id=run_id,
            node_id=node.id,
            action_name=action_name,
            params=params,
            fn=_invoke,
            compensator=spec.compensator,
            compensable=spec.compensable,
            on_commit=on_commit,
        )
        # the ledger keeps the real attempt count (claims + in-call retries)
        self.store.set_action_attempts(
            outcome.ledger_id, outcome.attempts + retry_counter["count"]
        )
        if outcome.deduplicated:
            self._timeline(
                context,
                "action.deduplicated",
                node.id,
                f"{action_name} served from the ledger, the side effect was not repeated",
            )
        self.store.update_run(run_id, status=RunStatus.RUNNING)
        return (
            {
                "action": action_name,
                "result": outcome.result,
                "deduplicated": outcome.deduplicated,
                "ledger_id": outcome.ledger_id,
                "idempotency_key": outcome.idempotency_key,
            },
            False,
        )

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _resolve_inputs(workflow: Workflow, inputs: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        """Merge the declared input defaults and coerce the declared types."""
        resolved: Dict[str, Any] = dict(inputs or {})
        for key, spec in (workflow.inputs_schema or {}).items():
            if not isinstance(spec, dict):
                continue
            if resolved.get(key) is None and "default" in spec:
                resolved[key] = spec["default"]
            value = resolved.get(key)
            declared = str(spec.get("type", "")).lower()
            if value is None:
                continue
            try:
                if declared == "integer":
                    resolved[key] = int(value)
                elif declared == "number":
                    resolved[key] = float(value)
                elif declared == "boolean":
                    resolved[key] = (
                        value if isinstance(value, bool) else str(value).strip().lower() in ("1", "true", "yes", "on")
                    )
                elif declared == "string":
                    resolved[key] = str(value)
            except (TypeError, ValueError):
                continue
        return resolved

    def _register_node_faults(self, workflow: Workflow, injector: FaultInjector) -> None:
        for node in workflow.nodes:
            spec = _cfg(node, "fault", None)
            if not spec:
                continue
            payload = dict(spec)
            payload.setdefault("target", node.id)
            injector.register(payload)

    def _build_prompt(
        self, node: Node, workflow: Workflow, context: Dict[str, Any], role: str
    ) -> str:
        if node.config.prompt:
            return str(node.config.prompt)
        inputs = json.dumps(
            self._budgeted(context, node.id, "inputs", context.get("inputs", {})),
            ensure_ascii=False,
            default=str,
        )
        if role == "worker":
            allowed = ", ".join(self.registry.invokable_names())
            target = node.config.target_action or node.config.action or ""
            contract = ""
            if target and self.registry.has(target):
                action_spec = self.registry.get(target)
                required = ", ".join(action_spec.required_params) or "none"
                optional = (
                    ", ".join(
                        f"{key} ({meaning})"
                        for key, meaning in sorted(action_spec.optional_params.items())
                    )
                    or "none"
                )
                contract = (
                    f"The action {target} REQUIRES these params keys: {required}. "
                    f"Optional keys: {optional}. "
                )
            expected = json.dumps(
                self._budgeted(
                    context, node.id, "params", self._resolve_params(node, context, workflow)
                ),
                ensure_ascii=False,
                default=str,
            )
            return (
                f"You are the worker agent of workflow {workflow.id}. "
                f"Node {node.id} must produce the parameters of exactly ONE business action. "
                f"Allowed actions: {allowed}. Expected action for this node: {target}. "
                f"{contract}"
                f"The workflow expects exactly these parameter values: {expected}. "
                f"Inputs: {inputs}. "
                "params MUST be a JSON object that contains every required key with the "
                "expected value. Answer with a single JSON object using the keys "
                "action_name, params, rationale - and nothing else."
            )
        if role == "critic":
            return (
                f"You are the critic agent of workflow {workflow.id}. Review the upstream output "
                f"of node {node.id} and decide whether the change may continue. "
                f"Inputs: {inputs}. "
                "Answer with a single JSON object using the keys score (0..1), approved (bool), "
                "risks (list of strings), reasoning - and nothing else."
            )
        if role == "planner":
            return (
                f"You are the planner agent of workflow {workflow.id}. "
                f"Decompose the work of node {node.id} into an ordered plan. "
                f"Inputs: {inputs}. "
                "Answer with a single JSON object using the keys goal, steps (list of "
                "{id, description, target_action}), risk_level (low|medium|high) - and nothing else."
            )
        return (
            f"You are the {role} of workflow {workflow.id} ({workflow.name}). "
            f"Node: {node.id} - {node.description}. Inputs: {inputs}"
        )

    def _eval_context(self, context: Dict[str, Any], workflow: Optional[Workflow] = None) -> Dict[str, Any]:
        ctx: Dict[str, Any] = {"inputs": context.get("inputs", {})}
        nodes = context.get("nodes", {}) or {}
        ctx.update(nodes)
        ctx["nodes"] = nodes
        if workflow is not None:
            ctx["vars"] = workflow.variables
        return ctx

    def _evaluate(
        self,
        expression: str,
        context: Dict[str, Any],
        workflow: Optional[Workflow] = None,
    ) -> bool:
        try:
            return evaluate_condition(expression, self._eval_context(context, workflow))
        except ExpressionError:
            return False

    def _route_enabled(
        self,
        dag: Dag,
        node_id: str,
        context: Dict[str, Any],
        workflow: Optional[Workflow] = None,
    ) -> bool:
        incoming = dag.incoming.get(node_id, [])
        if not incoming:
            return True
        for edge in incoming:
            if not edge.when:
                return True
            if is_else_condition(edge.when):
                # a default fallback branch only runs when no sibling branch matched
                if self._source_branch_taken(dag, edge.from_, context, workflow):
                    continue
                return True
            if self._evaluate(edge.when, context, workflow):
                return True
        return False

    def _source_branch_taken(
        self,
        dag: Dag,
        source: str,
        context: Dict[str, Any],
        workflow: Optional[Workflow] = None,
    ) -> bool:
        """True when a conditional branch of `source` already matched."""
        for edge in dag.outgoing.get(source, []):
            if not edge.when or is_else_condition(edge.when):
                continue
            if self._evaluate(edge.when, context, workflow):
                return True
        return False

    def _resolve_params(
        self,
        node: Node,
        context: Dict[str, Any],
        workflow: Optional[Workflow] = None,
    ) -> Dict[str, Any]:
        raw = dict(node.config.params or {})
        eval_ctx = self._eval_context(context, workflow)
        resolved: Dict[str, Any] = {}
        for key, value in raw.items():
            resolved[key] = self._resolve_value(value, eval_ctx)
        return resolved

    def _resolve_value(self, value: Any, eval_ctx: Dict[str, Any]) -> Any:
        if isinstance(value, str):
            match = _TEMPLATE_RE.match(value)
            if match:
                # the whole string is one template: keep the resolved type
                return self._lookup(eval_ctx, match.group(1))
            if "{{" in value:
                # a template inside a larger string: interpolate as text. An
                # unresolved path renders as an empty string instead of the
                # literal "None".
                return _INLINE_TEMPLATE_RE.sub(
                    lambda item: str(self._lookup(eval_ctx, item.group(1)) or ""),
                    value,
                )
            return value
        if isinstance(value, dict):
            return {key: self._resolve_value(item, eval_ctx) for key, item in value.items()}
        if isinstance(value, list):
            return [self._resolve_value(item, eval_ctx) for item in value]
        return value

    def _lookup(self, eval_ctx: Dict[str, Any], path: str) -> Any:
        current: Any = eval_ctx
        for part in path.split("."):
            if isinstance(current, dict) and part in current:
                current = current[part]
            elif isinstance(current, dict) and part == "inputs":
                current = current.get("inputs", {})
            else:
                return None
        return current

    def _mark_node(
        self,
        run_id: str,
        node_id: str,
        node: Node,
        status: NodeStatus,
        *,
        output: Optional[Dict[str, Any]] = None,
        error: Optional[str] = None,
    ) -> None:
        fields: Dict[str, Any] = {"status": status, "finished_at": utcnow()}
        if output is not None:
            fields["output_json"] = json.dumps(output, ensure_ascii=False, default=str)
        if error is not None:
            fields["error"] = error
        self.store.upsert_node(run_id, node_id, node.type.value, **fields)

    def _timeline(
        self, context: Dict[str, Any], kind: str, node_id: Optional[str], message: str
    ) -> None:
        events = context.setdefault("timeline", [])
        events.append(
            {"ts": utcnow(), "kind": kind, "node_id": node_id, "message": message}
        )

    def _collect_result(self, run_id: str) -> RunResult:
        row = self.store.get_run(run_id) or {}
        context = json.loads(row.get("context_json") or "{}")
        nodes = []
        for item in self.store.get_nodes(run_id):
            nodes.append(
                {
                    "node_id": item["node_id"],
                    "node_type": item["node_type"],
                    "status": item["status"],
                    "duration_ms": item.get("duration_ms"),
                    "started_at": item.get("started_at"),
                    "finished_at": item.get("finished_at"),
                    "error": item.get("error"),
                    "error_type": item.get("error_type"),
                    "output": json.loads(item["output_json"]) if item.get("output_json") else None,
                }
            )
        actions = [
            {
                "ledger_id": item["ledger_id"],
                "node_id": item["node_id"],
                "action_name": item["action_name"],
                "status": item["status"],
                "idempotency_key": item["idempotency_key"],
                "compensable": bool(item["compensable"]),
                "error": item.get("error"),
                "committed_at": item.get("committed_at"),
            }
            for item in self.store.list_actions(run_id)
        ]
        compensations = [
            {
                "comp_id": item["comp_id"],
                "action_name": item["action_name"],
                "compensator": item.get("compensator"),
                "compensable": bool(item["compensable"]),
                "status": item["status"],
                "error": item.get("error"),
                "submitted_at": item.get("submitted_at"),
                "finished_at": item.get("finished_at"),
            }
            for item in self.store.list_compensations(run_id)
        ]
        approvals = [item.to_dict() for item in self.approvals.list(run_id)]
        status = RunStatus(row.get("status", RunStatus.PENDING.value))
        interventions = context.get("interventions") or self._rebuild_interventions(run_id)
        return RunResult(
            run_id=run_id,
            workflow_id=row.get("workflow_id", ""),
            status=status,
            nodes=nodes,
            timeline=context.get("timeline", []),
            compensations=compensations,
            actions=actions,
            approvals=approvals,
            interventions=interventions,
            error=row.get("error"),
            context=context,
        )

    def _rebuild_interventions(self, run_id: str) -> List[Dict[str, Any]]:
        """Rebuild the manual intervention list from the compensation log."""
        rebuilt: List[Dict[str, Any]] = []
        for item in self.store.list_compensations(run_id):
            if item.get("status") in ("FAILED", "SKIPPED_NON_COMPENSABLE"):
                rebuilt.append(
                    {
                        "action": item.get("action_name"),
                        "compensator": item.get("compensator"),
                        "node_id": item.get("node_id"),
                        "reason": item.get("error")
                        or "irreversible side effect - manual intervention required",
                        "comp_id": item.get("comp_id"),
                    }
                )
        return rebuilt
