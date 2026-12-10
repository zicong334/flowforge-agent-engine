"""Character budgets for context handed to the LLM layer.

Agent runtimes leak cost through the side door: node outputs grow, the next
prompt carries everything, and a long chain ends up paying for (and
diluting the model's attention with) stale bulk. ``clip_for_budget`` keeps
the payload under a hard character budget with two escalating, observable
strategies:

1. per-string clipping - every string longer than ``budget // 8`` keeps a
   prefix plus an explicit ``[+N chars truncated]`` marker;
2. structural preview - if the clipped value still does not fit, it is
   replaced by a ``{"_clipped": ...}`` envelope holding a head preview.

The clipped copy is always a new object: the live in-memory run context
(used for condition routing and parameter interpolation) keeps the full
values, only what the model sees is budgeted.
"""
from __future__ import annotations

import json
from typing import Any, Dict, Tuple

TRUNCATION_SUFFIX = " chars truncated]"


def _clip_strings(value: Any, per_string: int) -> Any:
    if isinstance(value, str):
        if len(value) > per_string:
            return value[:per_string] + f"[+{len(value) - per_string}" + TRUNCATION_SUFFIX
        return value
    if isinstance(value, dict):
        return {str(k): _clip_strings(v, per_string) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_clip_strings(item, per_string) for item in value]
    return value


def _size(value: Any) -> int:
    return len(json.dumps(value, ensure_ascii=False, default=str))


def clip_for_budget(value: Any, budget: int) -> Tuple[Any, bool]:
    """Return (clipped_value, was_clipped) so the caller can log the event."""
    if budget <= 0:
        return value, False
    if _size(value) <= budget:
        return value, False
    clipped = _clip_strings(value, max(64, budget // 8))
    if _size(clipped) <= budget:
        return clipped, True
    preview = json.dumps(clipped, ensure_ascii=False, default=str)[: budget // 2]
    envelope: Dict[str, Any] = {
        "_clipped": True,
        "_chars": _size(value),
        "_budget": budget,
        "_preview": preview,
    }
    return envelope, True
