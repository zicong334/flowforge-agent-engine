"""Strict Pydantic schemas every LLM response must satisfy.

Real models drift in field naming ("action" vs "action_name", "rating" vs
"score"), so every field declares a set of accepted aliases and a small set
of normalisers. The schema stays strict about meaning (a critic score is
still a number inside [0, 1]) while tolerating the naming noise.
"""
from __future__ import annotations

import json
from typing import Any, Dict, List, Literal, Optional

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator


class PlannedStep(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    id: str = Field(validation_alias=AliasChoices("id", "step_id", "name"))
    description: str = Field(
        default="",
        validation_alias=AliasChoices("description", "desc", "detail", "details", "task"),
    )
    target_action: Optional[str] = Field(
        default=None,
        validation_alias=AliasChoices("target_action", "action", "action_name", "tool"),
    )
    expected_outputs: List[str] = Field(
        default_factory=list,
        validation_alias=AliasChoices("expected_outputs", "outputs", "expect"),
    )


class PlannerPlan(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    goal: str = Field(
        validation_alias=AliasChoices("goal", "objective", "task", "summary", "purpose")
    )
    steps: List[PlannedStep] = Field(
        default_factory=list,
        validation_alias=AliasChoices("steps", "plan_steps", "actions", "plan", "items"),
    )
    risk_level: Literal["low", "medium", "high"] = Field(
        default="low", validation_alias=AliasChoices("risk_level", "risk", "level")
    )
    notes: str = Field(default="", validation_alias=AliasChoices("notes", "note", "comment"))

    @field_validator("risk_level", mode="before")
    @classmethod
    def _normalize_risk(cls, value: Any) -> Any:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @field_validator("steps")
    @classmethod
    def _at_least_one_step(cls, value: List[PlannedStep]) -> List[PlannedStep]:
        if not value:
            raise ValueError("a plan must contain at least one step")
        return value


class WorkerActionSpec(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    action_name: str = Field(
        validation_alias=AliasChoices("action_name", "action", "tool", "function", "name")
    )
    params: Dict[str, Any] = Field(
        default_factory=dict,
        validation_alias=AliasChoices("params", "parameters", "arguments", "args", "input"),
    )
    rationale: str = Field(
        default="",
        validation_alias=AliasChoices("rationale", "reason", "reasoning", "explanation"),
    )
    preconditions: List[str] = Field(
        default_factory=list,
        validation_alias=AliasChoices("preconditions", "precondition", "requirements"),
    )

    @field_validator("action_name")
    @classmethod
    def _non_empty(cls, value: str) -> str:
        if not value or not value.strip():
            raise ValueError("action_name must not be empty")
        return value.strip()

    @field_validator("params", mode="before")
    @classmethod
    def _coerce_params(cls, value: Any) -> Any:
        """Accept a JSON encoded object, never silently swallow the parameters.

        A model sometimes answers with `params` as a JSON string. That is
        recoverable, so it is parsed. Anything that is not an object is a
        schema violation and must raise so the repair loop is triggered -
        returning `{}` here would drop the parameters without any signal.
        """
        if value is None:
            return {}
        if isinstance(value, str):
            text = value.strip()
            if not text:
                raise ValueError("params must be a JSON object, got an empty string")
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"params must be a JSON object, got a string that is not JSON: {exc}"
                ) from exc
            if not isinstance(parsed, dict):
                raise ValueError(
                    f"params must be a JSON object, got {type(parsed).__name__}"
                )
            return parsed
        return value


class CriticReview(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    score: float = Field(
        ge=0.0,
        le=1.0,
        validation_alias=AliasChoices("score", "rating", "confidence", "quality", "score_value"),
    )
    approved: bool = Field(
        validation_alias=AliasChoices("approved", "pass", "passed", "ok", "accept", "is_approved")
    )
    risks: List[str] = Field(
        default_factory=list, validation_alias=AliasChoices("risks", "risk", "issues", "concerns")
    )
    reasoning: str = Field(
        default="",
        validation_alias=AliasChoices("reasoning", "reason", "explanation", "rationale"),
    )
    required_followups: List[str] = Field(
        default_factory=list,
        validation_alias=AliasChoices("required_followups", "followups", "follow_ups", "actions"),
    )

    @field_validator("score", mode="before")
    @classmethod
    def _normalize_score(cls, value: Any) -> Any:
        if isinstance(value, str):
            try:
                value = float(value.strip().rstrip("%"))
            except ValueError:
                return value
        if isinstance(value, (int, float)) and value > 1.0 and value <= 100.0:
            return float(value) / 100.0
        return value

    @field_validator("approved", mode="before")
    @classmethod
    def _coerce_approved(cls, value: Any) -> Any:
        if isinstance(value, str):
            lowered = value.strip().lower()
            if lowered in ("true", "yes", "y", "1", "approved", "pass", "passed", "ok"):
                return True
            if lowered in ("false", "no", "n", "0", "rejected", "fail", "failed", "blocked"):
                return False
        return value

    @field_validator("risks", "required_followups", mode="before")
    @classmethod
    def _coerce_list(cls, value: Any) -> Any:
        if value is None:
            return []
        if isinstance(value, str):
            return [value]
        return value


class GenericPayload(BaseModel):
    """Fallback schema for calls that do not request a specific structure."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)


SCHEMAS: Dict[str, type[BaseModel]] = {
    "planner_plan": PlannerPlan,
    "worker_action_spec": WorkerActionSpec,
    "critic_review": CriticReview,
    "generic": GenericPayload,
}


def schema_model(name: str | None) -> type[BaseModel]:
    """Resolve a schema name to its model class (defaults to generic)."""
    if not name:
        return GenericPayload
    try:
        return SCHEMAS[name]
    except KeyError as exc:
        raise KeyError(f"unknown schema {name!r}; available: {sorted(SCHEMAS)}") from exc
