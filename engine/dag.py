"""DAG construction, static validation and dependency analysis."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence

from .dsl import Edge, Node, NodeType, Workflow
from .errors import DagValidationError
from .expr import ExpressionError, is_else_condition, parse_condition


@dataclass(frozen=True)
class DagIssue:
    code: str
    message: str
    node_id: Optional[str] = None

    def to_dict(self) -> dict:
        return {"code": self.code, "message": self.message, "node_id": self.node_id}


@dataclass
class Dag:
    """An immutable view over a validated workflow graph."""

    workflow: Workflow
    nodes: Dict[str, Node] = field(default_factory=dict)
    hard_deps: Dict[str, List[str]] = field(default_factory=dict)
    incoming: Dict[str, List[Edge]] = field(default_factory=dict)
    outgoing: Dict[str, List[Edge]] = field(default_factory=dict)
    roots: List[str] = field(default_factory=list)

    def deps(self, node_id: str) -> List[str]:
        """All upstream dependencies (hard requires + conditional edge sources)."""
        hard = list(self.hard_deps.get(node_id, []))
        conditional = [edge.from_ for edge in self.incoming.get(node_id, [])]
        seen: List[str] = []
        for item in hard + conditional:
            if item not in seen:
                seen.append(item)
        return seen

    def to_dict(self) -> dict:
        return {
            "nodes": {nid: node.model_dump(mode="json") for nid, node in self.nodes.items()},
            "edges": [edge.model_dump(mode="json", by_alias=True) for edge in self.outgoing_edge_list()],
        }

    def outgoing_edge_list(self) -> List[Edge]:
        edges: List[Edge] = []
        for node_edges in self.outgoing.values():
            edges.extend(node_edges)
        return edges


def build_dag(workflow: Workflow) -> Dag:
    """Build the dependency view of a workflow (no validation yet)."""
    nodes: Dict[str, Node] = {}
    hard_deps: Dict[str, List[str]] = {}
    incoming: Dict[str, List[Edge]] = {}
    outgoing: Dict[str, List[Edge]] = {}
    for node in workflow.nodes:
        nodes[node.id] = node
        hard_deps.setdefault(node.id, [])
        incoming.setdefault(node.id, [])
        outgoing.setdefault(node.id, [])
    for node in workflow.nodes:
        for dep in node.requires:
            if dep not in hard_deps[node.id]:
                hard_deps[node.id].append(dep)
    for edge in workflow.edges:
        incoming.setdefault(edge.to, []).append(edge)
        outgoing.setdefault(edge.from_, []).append(edge)
    roots = [nid for nid, deps in hard_deps.items() if not deps and not incoming.get(nid)]
    return Dag(
        workflow=workflow,
        nodes=nodes,
        hard_deps=hard_deps,
        incoming=incoming,
        outgoing=outgoing,
        roots=roots,
    )


def validate_dag(dag: Dag, registry: Any = None) -> List[DagIssue]:
    """Return every structural problem found in the DAG."""
    issues: List[DagIssue] = []
    workflow = dag.workflow

    if not workflow.nodes:
        # an empty workflow would otherwise validate cleanly and then "succeed"
        # without doing anything at all
        issues.append(DagIssue("empty_workflow", "workflow declares no nodes"))
        return issues

    seen: Dict[str, int] = {}
    for node in workflow.nodes:
        seen[node.id] = seen.get(node.id, 0) + 1
    for node_id, count in seen.items():
        if count > 1:
            issues.append(DagIssue("duplicate_node_id", f"node id {node_id!r} is declared {count} times", node_id))

    known = set(dag.nodes)
    for node in workflow.nodes:
        for dep in node.requires:
            if dep not in known:
                issues.append(DagIssue("unknown_dependency", f"node {node.id!r} requires unknown node {dep!r}", node.id))
            if dep == node.id:
                issues.append(DagIssue("self_loop", f"node {node.id!r} requires itself", node.id))
        if node.when:
            try:
                parse_condition(node.when)
            except ExpressionError as exc:
                issues.append(DagIssue("invalid_condition", f"node {node.id!r}: {exc}", node.id))
        if node.type is NodeType.ACTION_NODE:
            if not node.config.action:
                issues.append(DagIssue("missing_action", f"action node {node.id!r} does not declare config.action", node.id))
            elif registry is not None and not registry.has(node.config.action):
                issues.append(
                    DagIssue(
                        "unregistered_action",
                        f"action node {node.id!r} references unregistered action {node.config.action!r}",
                        node.id,
                    )
                )
            elif registry is not None and not registry.get(node.config.action).invocable:
                issues.append(
                    DagIssue(
                        "non_invocable_action",
                        f"action node {node.id!r} references compensation-only action "
                        f"{node.config.action!r} which cannot be invoked by a node",
                        node.id,
                    )
                )
        if node.type is NodeType.WORKER_AGENT and not (node.config.target_action or node.config.action):
            issues.append(
                DagIssue(
                    "missing_target_action",
                    f"worker node {node.id!r} does not declare config.target_action",
                    node.id,
                )
            )

    for edge in workflow.edges:
        if edge.from_ not in known:
            issues.append(DagIssue("unknown_edge_source", f"edge source {edge.from_!r} is not a node", edge.from_))
        if edge.to not in known:
            issues.append(DagIssue("unknown_edge_target", f"edge target {edge.to!r} is not a node", edge.to))
        if edge.from_ == edge.to:
            issues.append(DagIssue("self_loop", f"edge {edge.from_!r} -> {edge.to!r} is a self loop", edge.from_))
        if edge.when and not is_else_condition(edge.when):
            try:
                parse_condition(edge.when)
            except ExpressionError as exc:
                issues.append(DagIssue("invalid_condition", f"edge {edge.from_!r}->{edge.to!r}: {exc}", edge.from_))

    issues.extend(_detect_cycles(dag, known))
    issues.extend(_detect_orphans(dag, known))
    return issues


def _detect_cycles(dag: Dag, known: set) -> List[DagIssue]:
    issues: List[DagIssue] = []
    WHITE, GREY, BLACK = 0, 1, 2
    color: Dict[str, int] = {nid: WHITE for nid in known}
    stack: List[str] = []

    def visit(node_id: str) -> None:
        color[node_id] = GREY
        stack.append(node_id)
        for dep in dag.deps(node_id):
            if dep not in color:
                continue
            if color[dep] == GREY:
                cycle = stack[stack.index(dep):] + [dep]
                issues.append(DagIssue("cycle_detected", " -> ".join(cycle), dep))
            elif color[dep] == WHITE:
                visit(dep)
        stack.pop()
        color[node_id] = BLACK

    for node_id in sorted(known):
        if color[node_id] == WHITE:
            visit(node_id)
    return issues


def _detect_orphans(dag: Dag, known: set) -> List[DagIssue]:
    issues: List[DagIssue] = []
    roots = [nid for nid in known if not dag.deps(nid)]
    if not roots and known:
        issues.append(DagIssue("no_root_node", "workflow has no root node (every node depends on another)"))
        return issues
    reachable = set()
    stack = list(roots)
    while stack:
        current = stack.pop()
        if current in reachable:
            continue
        reachable.add(current)
        for node_id, node in dag.nodes.items():
            if current in dag.deps(node_id) and node_id not in reachable:
                stack.append(node_id)
    for node_id in sorted(known - reachable):
        issues.append(DagIssue("orphan_node", f"node {node_id!r} is not reachable from any root", node_id))
    return issues


def validate_workflow(workflow: Workflow, registry: Any = None) -> Dag:
    """Validate a workflow statically and return the validated DAG.

    Raises :class:`DagValidationError` when any issue is found.
    """
    dag = build_dag(workflow)
    issues = validate_dag(dag, registry)
    if issues:
        raise DagValidationError([issue.to_dict() for issue in issues])
    return dag
