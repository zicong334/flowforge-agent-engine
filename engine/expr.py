"""A tiny, side-effect free expression language for conditional routing.

Conditions are written as Python-like expressions and evaluated against the run
context, e.g.

    critic.score >= 0.7 and inputs.env == "prod"
    gate.decision != "REJECTED"

The evaluator parses with `ast` and only accepts a whitelist of read-only nodes,
so a workflow author can never execute arbitrary code.
"""
from __future__ import annotations

import ast
from typing import Any, Optional


class ExpressionError(ValueError):
    """Raised when a condition expression is malformed or unsafe."""


_ALLOWED = (
    ast.Expression,
    ast.BoolOp,
    ast.And,
    ast.Or,
    ast.UnaryOp,
    ast.Not,
    ast.USub,
    ast.Compare,
    ast.Eq,
    ast.NotEq,
    ast.Lt,
    ast.LtE,
    ast.Gt,
    ast.GtE,
    ast.In,
    ast.NotIn,
    ast.Name,
    ast.Attribute,
    ast.Subscript,
    ast.Constant,
    ast.List,
    ast.Tuple,
    ast.Dict,
    ast.Set,
    ast.Load,
)

_MAX_NODES = 200


_JSON_LITERALS = {"true": "True", "false": "False", "null": "None"}


def normalize_literals(source: str) -> str:
    """Allow JSON style true/false/null inside conditions (outside strings)."""
    out: list = []
    quote = None
    index = 0
    while index < len(source):
        char = source[index]
        if quote:
            out.append(char)
            if char == chr(92) and index + 1 < len(source):
                out.append(source[index + 1])
                index += 2
                continue
            if char == quote:
                quote = None
            index += 1
            continue
        if char == chr(39) or char == chr(34):
            quote = char
            out.append(char)
            index += 1
            continue
        if char.isalpha() or char == "_":
            end = index
            while end < len(source) and (source[end].isalnum() or source[end] == "_"):
                end += 1
            word = source[index:end]
            previous = out[-1] if out else ""
            if previous == ".":
                # an attribute name (obj.null / flags.true) is never a literal
                out.append(word)
            else:
                out.append(_JSON_LITERALS.get(word.lower(), word))
            index = end
            continue
        out.append(char)
        index += 1
    return "".join(out)


def is_else_condition(expression: Optional[str]) -> bool:
    """The reserved 'else' keyword marks a default fallback branch."""
    return bool(expression) and expression.strip().lower() == "else"


def parse_condition(expression: str) -> ast.Expression:
    """Parse and whitelist-check a condition expression."""
    if not expression or not expression.strip():
        raise ExpressionError("empty condition expression")
    if is_else_condition(expression):
        raise ExpressionError("the reserved 'else' condition is handled by the router")
    try:
        tree = ast.parse(normalize_literals(expression.strip()), mode="eval")
    except SyntaxError as exc:  # pragma: no cover - defensive
        raise ExpressionError(f"invalid condition syntax: {exc}") from exc

    count = 0
    for node in ast.walk(tree):
        count += 1
        if count > _MAX_NODES:
            raise ExpressionError("condition expression is too complex")
        if not isinstance(node, _ALLOWED):
            raise ExpressionError(f"unsupported syntax in condition: {type(node).__name__}")
        if isinstance(node, ast.Attribute) and node.attr.startswith("_"):
            raise ExpressionError(
                f"private attribute access is not allowed in conditions: {node.attr}"
            )
        if isinstance(node, ast.Name) and node.id.startswith("_"):
            raise ExpressionError(
                f"private identifiers are not allowed in conditions: {node.id}"
            )
    return tree


def evaluate_condition(expression: str, context: dict[str, Any]) -> bool:
    """Evaluate a condition expression against a context mapping."""
    tree = parse_condition(expression)
    value = _eval(tree.body, context)
    return bool(value)


def _eval(node: ast.AST, ctx: dict[str, Any]) -> Any:
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name):
        return _resolve_name(node.id, ctx)
    if isinstance(node, ast.Attribute):
        return _resolve_attribute(_eval(node.value, ctx), node.attr)
    if isinstance(node, ast.Subscript):
        target = _eval(node.value, ctx)
        key = _eval(node.slice, ctx) if not isinstance(node.slice, ast.Slice) else node.slice
        if isinstance(key, ast.Slice):
            raise ExpressionError("slice expressions are not supported")
        try:
            return target[key]
        except (KeyError, IndexError, TypeError) as exc:
            raise ExpressionError(f"cannot resolve subscript: {exc}") from exc
    if isinstance(node, ast.List):
        return [_eval(e, ctx) for e in node.elts]
    if isinstance(node, ast.Tuple):
        return tuple(_eval(e, ctx) for e in node.elts)
    if isinstance(node, ast.Set):
        return {_eval(e, ctx) for e in node.elts}
    if isinstance(node, ast.Dict):
        return {_eval(k, ctx): _eval(v, ctx) for k, v in zip(node.keys, node.values) if k is not None}
    if isinstance(node, ast.BoolOp):
        if isinstance(node.op, ast.And):
            result: Any = True
            for value in node.values:
                result = _eval(value, ctx)
                if not result:
                    return result
            return result
        result = False
        for value in node.values:
            result = _eval(value, ctx)
            if result:
                return result
        return result
    if isinstance(node, ast.UnaryOp):
        if isinstance(node.op, ast.Not):
            return not _eval(node.operand, ctx)
        if isinstance(node.op, ast.USub):
            return -_eval(node.operand, ctx)
    if isinstance(node, ast.Compare):
        left = _eval(node.left, ctx)
        for op, comparator in zip(node.ops, node.comparators):
            right = _eval(comparator, ctx)
            if not _compare(op, left, right):
                return False
            left = right
        return True
    raise ExpressionError(f"unsupported expression node: {type(node).__name__}")


def _compare(op: ast.AST, left: Any, right: Any) -> bool:
    try:
        if isinstance(op, ast.Eq):
            return left == right
        if isinstance(op, ast.NotEq):
            return left != right
        if isinstance(op, ast.Lt):
            return left < right
        if isinstance(op, ast.LtE):
            return left <= right
        if isinstance(op, ast.Gt):
            return left > right
        if isinstance(op, ast.GtE):
            return left >= right
        if isinstance(op, ast.In):
            return left in right
        if isinstance(op, ast.NotIn):
            return left not in right
    except TypeError as exc:
        raise ExpressionError(f"cannot compare {type(left).__name__} with {type(right).__name__}") from exc
    raise ExpressionError(f"unsupported comparison {type(op).__name__}")


def _resolve_name(name: str, ctx: dict[str, Any]) -> Any:
    if name in ctx:
        return ctx[name]
    raise ExpressionError(f"unknown identifier in condition: {name}")


def _resolve_attribute(obj: Any, attr: str) -> Any:
    if isinstance(obj, dict):
        if attr in obj:
            return obj[attr]
        raise ExpressionError(f"unknown key in condition: {attr}")
    if hasattr(obj, attr):
        return getattr(obj, attr)
    raise ExpressionError(f"unknown attribute in condition: {attr}")
