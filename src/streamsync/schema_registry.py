"""Versioned JSON Schema registry with compatibility checking."""

from __future__ import annotations

from typing import Any, Literal

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError, ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from streamsync.models import SchemaRecord, SchemaVersionRecord

CompatibilityMode = Literal["BACKWARD", "FORWARD", "NONE"]
COMPATIBILITY_MODES: frozenset[str] = frozenset({"BACKWARD", "FORWARD", "NONE"})


class SchemaRegistryError(Exception):
    """Base error for schema registry operations."""


class SchemaNotFoundError(SchemaRegistryError):
    """Raised when a schema or version does not exist."""


class SchemaCompatibilityError(SchemaRegistryError):
    """Raised when a new schema version fails compatibility checks."""

    def __init__(self, message: str, reasons: list[str]) -> None:
        super().__init__(message)
        self.reasons = reasons


class SchemaValidationError(SchemaRegistryError):
    """Raised when a payload fails JSON Schema validation."""

    def __init__(self, message: str, errors: list[str]) -> None:
        super().__init__(message)
        self.errors = errors


def validate_schema_document(schema: dict[str, Any]) -> None:
    """Ensure the document is a valid Draft 2020-12 JSON Schema."""
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as exc:
        raise SchemaRegistryError(f"invalid JSON Schema: {exc.message}") from exc


def validate_payload(schema: dict[str, Any], payload: Any) -> None:
    """Validate a payload against a JSON Schema, raising on failure."""
    validator = Draft202012Validator(schema)
    errors = sorted(validator.iter_errors(payload), key=lambda err: list(err.path))
    if errors:
        messages = [_format_validation_error(err) for err in errors]
        raise SchemaValidationError("payload failed schema validation", messages)


def _format_validation_error(error: ValidationError) -> str:
    path = ".".join(str(part) for part in error.path) or "$"
    return f"{path}: {error.message}"


def _as_type_set(schema: dict[str, Any]) -> set[str]:
    declared = schema.get("type")
    if declared is None:
        return set()
    if isinstance(declared, list):
        return {str(item) for item in declared}
    return {str(declared)}


def _types_compatible(old_types: set[str], new_types: set[str]) -> bool:
    if not old_types or not new_types:
        return True
    if old_types <= new_types:
        return True
    # integer values remain valid numbers
    widened = set(old_types)
    if "integer" in widened:
        widened.add("number")
    return widened <= new_types


def check_backward_compatible(
    old_schema: dict[str, Any],
    new_schema: dict[str, Any],
    path: str = "$",
) -> list[str]:
    """Return reasons why new_schema cannot read data written with old_schema."""
    reasons: list[str] = []
    old_types = _as_type_set(old_schema)
    new_types = _as_type_set(new_schema)
    if not _types_compatible(old_types, new_types):
        reasons.append(
            f"{path}: type changed from {sorted(old_types)} to {sorted(new_types)}"
        )

    if "enum" in old_schema:
        old_enum = set(_freeze(v) for v in old_schema["enum"])
        if "enum" in new_schema:
            new_enum = set(_freeze(v) for v in new_schema["enum"])
            missing = old_enum - new_enum
            if missing:
                reasons.append(f"{path}: enum values removed: {sorted(map(str, missing))}")

    old_is_object = "object" in old_types or "properties" in old_schema or "required" in old_schema
    new_is_object = "object" in new_types or "properties" in new_schema or "required" in new_schema
    if old_is_object or new_is_object:
        old_props: dict[str, Any] = old_schema.get("properties") or {}
        new_props: dict[str, Any] = new_schema.get("properties") or {}
        old_required = set(old_schema.get("required") or [])
        new_required = set(new_schema.get("required") or [])

        added_required = new_required - old_required
        for field in sorted(added_required):
            reasons.append(
                f"{path}: cannot add required field '{field}' under BACKWARD compatibility"
            )

        new_additional = new_schema.get("additionalProperties", True)
        if new_additional is False:
            for field in sorted(old_props):
                if field not in new_props:
                    reasons.append(
                        f"{path}: removing field '{field}' is incompatible when "
                        "additionalProperties is false"
                    )

        for field, old_sub in old_props.items():
            new_sub = new_props.get(field)
            if isinstance(old_sub, dict) and isinstance(new_sub, dict):
                reasons.extend(
                    check_backward_compatible(old_sub, new_sub, f"{path}.{field}")
                )

    if "array" in old_types or "items" in old_schema:
        old_items = old_schema.get("items")
        new_items = new_schema.get("items")
        if isinstance(old_items, dict) and isinstance(new_items, dict):
            reasons.extend(check_backward_compatible(old_items, new_items, f"{path}[]"))

    return reasons


def check_forward_compatible(
    old_schema: dict[str, Any],
    new_schema: dict[str, Any],
) -> list[str]:
    """FORWARD compatibility is BACKWARD with the schemas swapped."""
    return check_backward_compatible(new_schema, old_schema)


def check_compatibility(
    mode: str,
    old_schema: dict[str, Any],
    new_schema: dict[str, Any],
) -> list[str]:
    """Run the requested compatibility check and return failure reasons."""
    normalized = mode.upper()
    if normalized not in COMPATIBILITY_MODES:
        raise SchemaRegistryError(f"unsupported compatibility mode: {mode}")
    if normalized == "NONE":
        return []
    if normalized == "BACKWARD":
        return check_backward_compatible(old_schema, new_schema)
    return check_forward_compatible(old_schema, new_schema)


def _freeze(value: Any) -> Any:
    if isinstance(value, dict):
        return tuple(sorted((k, _freeze(v)) for k, v in value.items()))
    if isinstance(value, list):
        return tuple(_freeze(v) for v in value)
    return value


async def get_schema_record(session: AsyncSession, name: str) -> SchemaRecord:
    """Load a schema family with versions or raise SchemaNotFoundError."""
    result = await session.execute(
        select(SchemaRecord)
        .options(selectinload(SchemaRecord.versions))
        .where(SchemaRecord.name == name)
    )
    record = result.scalar_one_or_none()
    if record is None:
        raise SchemaNotFoundError(f"schema '{name}' not found")
    return record


async def get_schema_version(
    session: AsyncSession,
    name: str,
    version: int | None = None,
) -> SchemaVersionRecord:
    """Return a specific or latest schema version."""
    record = await get_schema_record(session, name)
    if not record.versions:
        raise SchemaNotFoundError(f"schema '{name}' has no versions")
    if version is None:
        return record.versions[-1]
    for item in record.versions:
        if item.version == version:
            return item
    raise SchemaNotFoundError(f"schema '{name}' version {version} not found")


async def register_schema_version(
    session: AsyncSession,
    name: str,
    json_schema: dict[str, Any],
    compatibility: str = "BACKWARD",
) -> SchemaVersionRecord:
    """Register a new schema version after compatibility checks."""
    validate_schema_document(json_schema)
    mode = compatibility.upper()
    if mode not in COMPATIBILITY_MODES:
        raise SchemaRegistryError(f"unsupported compatibility mode: {compatibility}")

    result = await session.execute(
        select(SchemaRecord)
        .options(selectinload(SchemaRecord.versions))
        .where(SchemaRecord.name == name)
    )
    record = result.scalar_one_or_none()
    if record is None:
        record = SchemaRecord(name=name)
        session.add(record)
        await session.flush()
        version_number = 1
    else:
        latest = record.versions[-1] if record.versions else None
        version_number = 1 if latest is None else latest.version + 1
        if latest is not None:
            reasons = check_compatibility(mode, latest.json_schema, json_schema)
            if reasons:
                raise SchemaCompatibilityError(
                    f"schema '{name}' version {version_number} is not {mode} compatible",
                    reasons,
                )

    version = SchemaVersionRecord(
        schema_id=record.id,
        version=version_number,
        json_schema=json_schema,
        compatibility=mode,
    )
    session.add(version)
    await session.flush()
    await session.refresh(version)
    return version


async def list_schemas(session: AsyncSession) -> list[SchemaRecord]:
    """Return all schema families with versions."""
    result = await session.execute(
        select(SchemaRecord).options(selectinload(SchemaRecord.versions)).order_by(SchemaRecord.name)
    )
    return list(result.scalars().all())
