"""Additional engine and helper unit tests."""

from __future__ import annotations

import pytest

from streamsync.paths import delete_path, get_path, has_path, set_path
from streamsync.schema_registry import (
    SchemaValidationError,
    check_backward_compatible,
    check_compatibility,
    check_forward_compatible,
    validate_payload,
)
from tests.conftest import USER_SCHEMA_V1, USER_SCHEMA_V2_BACKWARD


def test_path_helpers_roundtrip() -> None:
    data: dict[str, object] = {}
    set_path(data, "user.email", "a@example.com")
    assert get_path(data, "user.email") == "a@example.com"
    assert has_path(data, "user.email")
    assert delete_path(data, "user.email")
    assert not has_path(data, "user.email")


def test_validate_payload_accepts_valid_event() -> None:
    validate_payload(
        USER_SCHEMA_V1,
        {"user_id": "u1", "email": "a@example.com", "status": "active"},
    )


def test_validate_payload_rejects_invalid_event() -> None:
    with pytest.raises(SchemaValidationError) as exc:
        validate_payload(USER_SCHEMA_V1, {"user_id": "u1"})
    assert exc.value.errors


def test_backward_allows_optional_field() -> None:
    reasons = check_backward_compatible(USER_SCHEMA_V1, USER_SCHEMA_V2_BACKWARD)
    assert reasons == []


def test_forward_check_is_swapped_backward() -> None:
    reasons = check_forward_compatible(USER_SCHEMA_V2_BACKWARD, USER_SCHEMA_V1)
    assert reasons == []


def test_none_compatibility_returns_no_reasons() -> None:
    reasons = check_compatibility("NONE", USER_SCHEMA_V1, {"type": "string"})
    assert reasons == []


def test_metrics_reset_and_render() -> None:
    from streamsync.metrics import MetricsRegistry

    registry = MetricsRegistry()
    registry.inc("ingested", 2)
    registry.observe_batch_latency(0.25)
    rendered = registry.render_prometheus()
    assert "streamsync_ingested_total 2.0" in rendered
    registry.reset()
    assert "streamsync_ingested_total 0.0" in registry.render_prometheus()
