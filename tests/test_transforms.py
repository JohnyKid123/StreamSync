"""Unit tests for declarative ETL transform stages."""

from __future__ import annotations

import hashlib

import pytest

from streamsync.transforms import FilterDrop, TransformError, apply_transforms, evaluate_filter


def test_rename_fields() -> None:
    result = apply_transforms(
        {"user_id": "u1", "email": "a@example.com"},
        [{"type": "rename_fields", "mapping": {"user_id": "id"}}],
    )
    assert result == {"id": "u1", "email": "a@example.com"}


def test_rename_nested_fields() -> None:
    result = apply_transforms(
        {"user": {"email": "a@example.com"}},
        [{"type": "rename_fields", "mapping": {"user.email": "contact"}}],
    )
    assert result["contact"] == "a@example.com"
    assert "email" not in result["user"]


def test_drop_fields() -> None:
    result = apply_transforms(
        {"keep": 1, "drop_me": 2, "nested": {"secret": "x", "ok": True}},
        [{"type": "drop_fields", "fields": ["drop_me", "nested.secret"]}],
    )
    assert result == {"keep": 1, "nested": {"ok": True}}


def test_filter_expr_keeps_matching_event() -> None:
    payload = {"status": "active", "amount": 12}
    result = apply_transforms(
        payload,
        [{"type": "filter_expr", "expr": "status == 'active' and amount > 10"}],
    )
    assert result == payload


def test_filter_expr_drops_non_matching_event() -> None:
    with pytest.raises(FilterDrop):
        apply_transforms(
            {"status": "inactive"},
            [{"type": "filter_expr", "expr": "payload.status == 'active'"}],
        )


def test_filter_expr_rejects_unsafe_syntax() -> None:
    with pytest.raises(TransformError):
        evaluate_filter("__import__('os').system('true')", {"status": "active"})


def test_mask_pii_redact() -> None:
    result = apply_transforms(
        {"email": "alex@example.com", "ssn": "123-45-6789"},
        [{"type": "mask_pii", "fields": ["email", "ssn"], "strategy": "redact"}],
    )
    assert result["email"] == "***"
    assert result["ssn"] == "***"


def test_mask_pii_hash() -> None:
    result = apply_transforms(
        {"email": "alex@example.com"},
        [{"type": "mask_pii", "fields": ["email"], "strategy": "hash"}],
    )
    assert result["email"] == hashlib.sha256(b"alex@example.com").hexdigest()


def test_mask_pii_partial() -> None:
    result = apply_transforms(
        {"ssn": "123456789"},
        [{"type": "mask_pii", "fields": ["ssn"], "strategy": "partial"}],
    )
    assert result["ssn"] == "*****6789"


def test_enrich_static() -> None:
    result = apply_transforms(
        {"user_id": "u1"},
        [{"type": "enrich_static", "fields": {"source": "streamsync", "version": 1}}],
    )
    assert result["source"] == "streamsync"
    assert result["version"] == 1


def test_enrich_static_without_overwrite() -> None:
    result = apply_transforms(
        {"source": "original"},
        [{"type": "enrich_static", "fields": {"source": "streamsync"}, "overwrite": False}],
    )
    assert result["source"] == "original"


def test_type_cast_success() -> None:
    result = apply_transforms(
        {"age": "42", "amount": "19.5", "active": "true"},
        [{"type": "type_cast", "casts": {"age": "int", "amount": "float", "active": "bool"}}],
    )
    assert result == {"age": 42, "amount": 19.5, "active": True}


def test_type_cast_failure() -> None:
    with pytest.raises(TransformError):
        apply_transforms(
            {"age": "not-a-number"},
            [{"type": "type_cast", "casts": {"age": "int"}}],
        )


def test_ordered_transform_stages() -> None:
    result = apply_transforms(
        {"user_id": "u1", "email": "alex@example.com", "tmp": "x", "age": "21"},
        [
            {"type": "drop_fields", "fields": ["tmp"]},
            {"type": "rename_fields", "mapping": {"user_id": "id"}},
            {"type": "mask_pii", "fields": ["email"], "strategy": "redact"},
            {"type": "type_cast", "casts": {"age": "int"}},
            {"type": "enrich_static", "fields": {"pipeline": "users"}},
        ],
    )
    assert result == {
        "id": "u1",
        "email": "***",
        "age": 21,
        "pipeline": "users",
    }


def test_unknown_transform_type() -> None:
    with pytest.raises(TransformError):
        apply_transforms({"a": 1}, [{"type": "explode"}])
