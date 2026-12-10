"""Declarative workflow DSL: JSON / YAML documents -> validated Pydantic models."""
from __future__ import annotations

import json
import os
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator

try:
    import yaml
except ImportError:  # pragma: no cover
    yaml = None  # type: ignore[assignment]


class NodeType(str, Enum):
    PLANNER_AGENT = "planner_agent"
    WORKER_AGENT = "worker_agent"
    CRITIC_AGENT = "critic_agent"
    ACTION_NODE = "action_node"
    APPROVAL_GATE = "approval_gate"

    @classmethod
    def agent_types(cls) -> set:
        return {cls.PLANNER_AGENT, cls.WORKER_AGENT, cls.CRITIC_AGENT}


class NodeConfig(BaseModel):
    """Node configuration. Unknown keys are preserved (`extra="allow"`)."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    prompt: Optional[str] = None
    output_schema: Optional[str] = Field(default=None, alias="schema")
    role: Optional[str] = None
    action: Optional[str] = None
    params: Dict[str, Any] = Field(default_factory=dict)
    compensator: Optional[str] = None
    high_risk: bool = False
    target_action: Optional[str] = None
    context_keys: List[str] = Field(default_factory=list)
    timeout_s: Optional[float] = None
    max_attempts: Optional[int] = None
    fault: Optional[Dict[str, Any]] = None


class Node(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: str
    type: NodeType
    requires: List[str] = Field(default_factory=list)
    when: Optional[str] = None
    description: str = ""
    config: NodeConfig = Field(default_factory=NodeConfig)

    @field_validator("id")
    @classmethod
    def _non_empty_id(cls, value: str) -> str:
        if not value or not value.strip():
            raise ValueError("node id must not be empty")
        return value.strip()


class Edge(BaseModel):
    """A dependency edge. `when` turns the edge into a conditional route."""

    model_config = ConfigDict(populate_by_name=True, extra="allow")

    from_: str = Field(alias="from")
    to: str
    when: Optional[str] = None


class Workflow(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: str
    version: str = "1.0"
    name: str = ""
    description: str = ""
    variables: Dict[str, Any] = Field(default_factory=dict)
    inputs_schema: Dict[str, Any] = Field(default_factory=dict)
    nodes: List[Node] = Field(default_factory=list)
    edges: List[Edge] = Field(default_factory=list)
    metadata: Dict[str, Any] = Field(default_factory=dict)

    def node(self, node_id: str) -> Optional[Node]:
        for item in self.nodes:
            if item.id == node_id:
                return item
        return None

    def to_dict(self) -> dict:
        return self.model_dump(mode="json", by_alias=True, exclude_none=False)


def workflow_from_dict(data: Dict[str, Any]) -> Workflow:
    """Build a :class:`Workflow` from a raw mapping."""
    if not isinstance(data, dict):
        raise ValueError("workflow document must be a mapping")
    return Workflow.model_validate(data)


def parse_workflow_text(
    text: str, *, source: str = "<string>", fmt: str | None = None
) -> Workflow:
    """Parse a JSON or YAML workflow document."""
    stripped = text.strip()
    if not stripped:
        raise ValueError(f"{source}: empty workflow document")
    if fmt == "json":
        try:
            return workflow_from_dict(json.loads(stripped))
        except json.JSONDecodeError as exc:
            raise ValueError(f"{source}: invalid JSON ({exc})") from exc
    if fmt in ("yaml", "yml"):
        if yaml is None:  # pragma: no cover
            raise ValueError(f"{source}: PyYAML is required to parse YAML workflows")
        try:
            return workflow_from_dict(yaml.safe_load(stripped))
        except yaml.YAMLError as exc:
            raise ValueError(f"{source}: invalid YAML ({exc})") from exc
    if stripped[0] in "{[" or stripped.startswith("---"):
        try:
            return workflow_from_dict(json.loads(stripped))
        except json.JSONDecodeError as exc:
            if yaml is None:
                raise ValueError(f"{source}: invalid JSON ({exc})") from exc
    if yaml is None:
        raise ValueError(f"{source}: PyYAML is required to parse YAML workflows")
    try:
        data = yaml.safe_load(stripped)
    except yaml.YAMLError as exc:
        raise ValueError(f"{source}: invalid YAML ({exc})") from exc
    return workflow_from_dict(data)


def load_workflow(source: Any, *, allow_path: bool = True) -> Workflow:
    """Load a workflow from a mapping, a file path, or raw JSON/YAML text.

    ``allow_path=False`` disables the filesystem probe entirely: untrusted
    callers (the HTTP API) must never learn whether an arbitrary server-side
    path exists through error messages or timing.
    """
    if isinstance(source, Workflow):
        return source
    if isinstance(source, dict):
        return workflow_from_dict(source)
    if isinstance(source, (bytes, bytearray)):
        source = source.decode("utf-8")
    if isinstance(source, os.PathLike):
        if not allow_path:
            raise ValueError("workflow path sources are not accepted here")
        source = os.fspath(source)
    if not isinstance(source, str):
        raise TypeError(f"cannot load workflow from {type(source).__name__}")

    if allow_path:
        try:
            is_path = os.path.exists(source)
        except (OSError, ValueError):  # pragma: no cover - long / invalid paths
            is_path = False
        if is_path and os.path.isfile(source):
            suffix = os.path.splitext(source)[1].lower()
            fmt = {".json": "json", ".yaml": "yaml", ".yml": "yaml"}.get(suffix)
            with open(source, "r", encoding="utf-8") as handle:
                return parse_workflow_text(handle.read(), source=source, fmt=fmt)
    return parse_workflow_text(source)


def dump_workflow(workflow: Workflow, fmt: str = "json") -> str:
    """Serialise a workflow back to JSON or YAML."""
    payload = workflow.to_dict()
    if fmt == "json":
        return json.dumps(payload, ensure_ascii=False, indent=2)
    if fmt in ("yaml", "yml"):
        if yaml is None:  # pragma: no cover
            raise RuntimeError("PyYAML is required to dump YAML workflows")
        return yaml.safe_dump(payload, allow_unicode=True, sort_keys=False)
    raise ValueError(f"unsupported dump format: {fmt}")
