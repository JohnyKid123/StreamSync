"""Declarative ETL transform stages."""

from __future__ import annotations

import ast
import hashlib
import operator
from collections.abc import Callable
from copy import deepcopy
from typing import Any

from streamsync.paths import delete_path, get_path, has_path, set_path

Transform = dict[str, Any]


class TransformError(Exception):
    """Raised when a transform stage cannot be applied."""


class FilterDrop(Exception):
    """Raised when a filter_expr stage drops the event."""


_SAFE_BINOPS: dict[type[ast.operator], Callable[[Any, Any], Any]] = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.Mod: operator.mod,
}
_SAFE_CMP: dict[type[ast.cmpop], Callable[[Any, Any], bool]] = {
    ast.Eq: operator.eq,
    ast.NotEq: operator.ne,
    ast.Lt: operator.lt,
    ast.LtE: operator.le,
    ast.Gt: operator.gt,
    ast.GtE: operator.ge,
    ast.In: lambda left, right: left in right,
    ast.NotIn: lambda left, right: left not in right,
}


def apply_transforms(payload: dict[str, Any], stages: list[Transform]) -> dict[str, Any]:
    """Apply ordered transform stages to a payload copy."""
    current = deepcopy(payload)
    for index, stage in enumerate(stages):
        stage_type = stage.get("type")
        try:
            current = _apply_stage(current, stage)
        except FilterDrop:
            raise
        except TransformError:
            raise
        except Exception as exc:  # noqa: BLE001 - convert unexpected transform failures
            raise TransformError(f"stage {index} ({stage_type}) failed: {exc}") from exc
        if not isinstance(current, dict):
            raise TransformError(f"stage {index} ({stage_type}) did not return an object")
    return current


def _apply_stage(payload: dict[str, Any], stage: Transform) -> dict[str, Any]:
    stage_type = stage.get("type")
    if stage_type == "rename_fields":
        return _rename_fields(payload, stage)
    if stage_type == "drop_fields":
        return _drop_fields(payload, stage)
    if stage_type == "filter_expr":
        return _filter_expr(payload, stage)
    if stage_type == "mask_pii":
        return _mask_pii(payload, stage)
    if stage_type == "enrich_static":
        return _enrich_static(payload, stage)
    if stage_type == "type_cast":
        return _type_cast(payload, stage)
    raise TransformError(f"unknown transform type: {stage_type}")


def _rename_fields(payload: dict[str, Any], stage: Transform) -> dict[str, Any]:
    mapping = stage.get("mapping")
    if not isinstance(mapping, dict) or not mapping:
        raise TransformError("rename_fields requires a non-empty mapping")
    for source, target in mapping.items():
        if not isinstance(source, str) or not isinstance(target, str):
            raise TransformError("rename_fields mapping keys and values must be strings")
        if has_path(payload, source):
            value = get_path(payload, source)
            delete_path(payload, source)
            set_path(payload, target, value)
    return payload


def _drop_fields(payload: dict[str, Any], stage: Transform) -> dict[str, Any]:
    fields = stage.get("fields")
    if not isinstance(fields, list) or not fields:
        raise TransformError("drop_fields requires a non-empty fields list")
    for field in fields:
        if not isinstance(field, str):
            raise TransformError("drop_fields entries must be strings")
        delete_path(payload, field)
    return payload


def _filter_expr(payload: dict[str, Any], stage: Transform) -> dict[str, Any]:
    expr = stage.get("expr")
    if not isinstance(expr, str) or not expr.strip():
        raise TransformError("filter_expr requires a non-empty expr")
    if not evaluate_filter(expr, payload):
        raise FilterDrop(f"event dropped by filter: {expr}")
    return payload


def _mask_pii(payload: dict[str, Any], stage: Transform) -> dict[str, Any]:
    fields = stage.get("fields")
    if not isinstance(fields, list) or not fields:
        raise TransformError("mask_pii requires a non-empty fields list")
    strategy = str(stage.get("strategy", "redact"))
    if strategy not in {"redact", "hash", "partial"}:
        raise TransformError(f"unsupported mask_pii strategy: {strategy}")
    for field in fields:
        if not isinstance(field, str):
            raise TransformError("mask_pii fields must be strings")
        if not has_path(payload, field):
            continue
        value = get_path(payload, field)
        set_path(payload, field, _mask_value(value, strategy))
    return payload


def _mask_value(value: Any, strategy: str) -> str:
    text = "" if value is None else str(value)
    if strategy == "redact":
        return "***"
    if strategy == "hash":
        return hashlib.sha256(text.encode("utf-8")).hexdigest()
    if len(text) <= 4:
        return "*" * len(text)
    return ("*" * (len(text) - 4)) + text[-4:]


def _enrich_static(payload: dict[str, Any], stage: Transform) -> dict[str, Any]:
    fields = stage.get("fields")
    if not isinstance(fields, dict) or not fields:
        raise TransformError("enrich_static requires a non-empty fields object")
    overwrite = bool(stage.get("overwrite", True))
    for key, value in fields.items():
        if not isinstance(key, str):
            raise TransformError("enrich_static field names must be strings")
        if overwrite or not has_path(payload, key):
            set_path(payload, key, value)
    return payload


def _type_cast(payload: dict[str, Any], stage: Transform) -> dict[str, Any]:
    casts = stage.get("casts")
    if not isinstance(casts, dict) or not casts:
        raise TransformError("type_cast requires a non-empty casts object")
    casters: dict[str, Callable[[Any], Any]] = {
        "int": _cast_int,
        "integer": _cast_int,
        "float": float,
        "number": float,
        "str": str,
        "string": str,
        "bool": _cast_bool,
        "boolean": _cast_bool,
    }
    for field, target in casts.items():
        if not isinstance(field, str) or not isinstance(target, str):
            raise TransformError("type_cast keys and values must be strings")
        caster = casters.get(target)
        if caster is None:
            raise TransformError(f"unsupported type_cast target: {target}")
        if not has_path(payload, field):
            raise TransformError(f"type_cast field '{field}' is missing")
        try:
            set_path(payload, field, caster(get_path(payload, field)))
        except (TypeError, ValueError) as exc:
            raise TransformError(f"cannot cast '{field}' to {target}: {exc}") from exc
    return payload


def _cast_int(value: Any) -> int:
    if isinstance(value, bool):
        raise ValueError("boolean cannot be cast to int")
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str) and value.strip():
        return int(value, 10)
    raise ValueError(f"cannot cast {value!r} to int")


def _cast_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"true", "1", "yes"}:
            return True
        if lowered in {"false", "0", "no"}:
            return False
    raise ValueError(f"cannot cast {value!r} to bool")


def evaluate_filter(expr: str, payload: dict[str, Any]) -> bool:
    """Evaluate a restricted boolean expression against a payload."""
    try:
        tree = ast.parse(expr, mode="eval")
    except SyntaxError as exc:
        raise TransformError(f"invalid filter expression: {exc}") from exc
    result = _eval_node(tree.body, payload)
    return bool(result)


def _eval_node(node: ast.AST, payload: dict[str, Any]) -> Any:
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name):
        if node.id == "payload":
            return payload
        if node.id in payload:
            return payload[node.id]
        if node.id in {"True", "False", "None"}:
            return {"True": True, "False": False, "None": None}[node.id]
        raise TransformError(f"unknown name in filter: {node.id}")
    if isinstance(node, ast.Attribute):
        target = _eval_node(node.value, payload)
        if isinstance(target, dict) and node.attr in target:
            return target[node.attr]
        raise TransformError(f"unknown attribute in filter: {node.attr}")
    if isinstance(node, ast.Subscript):
        target = _eval_node(node.value, payload)
        key = _eval_node(node.slice, payload)
        try:
            return target[key]
        except Exception as exc:  # noqa: BLE001
            raise TransformError(f"invalid subscript in filter: {exc}") from exc
    if isinstance(node, ast.BoolOp):
        if isinstance(node.op, ast.And):
            return all(bool(_eval_node(value, payload)) for value in node.values)
        if isinstance(node.op, ast.Or):
            return any(bool(_eval_node(value, payload)) for value in node.values)
        raise TransformError("unsupported boolean operator")
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
        return not bool(_eval_node(node.operand, payload))
    if isinstance(node, ast.BinOp):
        bin_impl = _SAFE_BINOPS.get(type(node.op))
        if bin_impl is None:
            raise TransformError("unsupported binary operator")
        return bin_impl(_eval_node(node.left, payload), _eval_node(node.right, payload))
    if isinstance(node, ast.Compare):
        left = _eval_node(node.left, payload)
        for op, comparator in zip(node.ops, node.comparators, strict=True):
            cmp_impl = _SAFE_CMP.get(type(op))
            if cmp_impl is None:
                raise TransformError("unsupported comparison operator")
            right = _eval_node(comparator, payload)
            if not cmp_impl(left, right):
                return False
            left = right
        return True
    if isinstance(node, ast.List):
        return [_eval_node(elt, payload) for elt in node.elts]
    if isinstance(node, ast.Tuple):
        return tuple(_eval_node(elt, payload) for elt in node.elts)
    raise TransformError(f"unsupported filter syntax: {type(node).__name__}")
