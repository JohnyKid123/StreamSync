"""Shared pytest fixtures for StreamSync."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient

from streamsync.config import Settings
from streamsync.main import create_app
from streamsync.metrics import metrics

USER_SCHEMA_V1: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["user_id", "email", "status"],
    "properties": {
        "user_id": {"type": "string"},
        "email": {"type": "string"},
        "status": {"type": "string", "enum": ["active", "inactive"]},
        "age": {"type": "integer"},
        "ssn": {"type": "string"},
        "amount": {"type": ["string", "number"]},
    },
}

USER_SCHEMA_V2_BACKWARD: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["user_id", "email", "status"],
    "properties": {
        "user_id": {"type": "string"},
        "email": {"type": "string"},
        "status": {"type": "string", "enum": ["active", "inactive"]},
        "age": {"type": "integer"},
        "ssn": {"type": "string"},
        "amount": {"type": ["string", "number"]},
        "country": {"type": "string"},
    },
}


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
async def app_settings(tmp_path: Path) -> Settings:
    metrics.reset()
    return Settings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'streamsync.db'}",
        data_dir=tmp_path / "data",
        webhook_retry_backoff_seconds=0.0,
        webhook_max_retries=2,
    )


@pytest.fixture
async def client(app_settings: Settings) -> AsyncIterator[AsyncClient]:
    app = create_app(app_settings)
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as async_client:
            yield async_client


async def register_schema(
    client: AsyncClient,
    name: str = "user.events",
    schema: dict[str, Any] | None = None,
    compatibility: str = "BACKWARD",
) -> dict[str, Any]:
    response = await client.post(
        f"/api/schemas/{name}/versions",
        json={"schema": schema or USER_SCHEMA_V1, "compatibility": compatibility},
    )
    assert response.status_code == 200, response.text
    return response.json()


async def create_pipeline(
    client: AsyncClient,
    *,
    name: str = "users-etl",
    topic: str = "users",
    schema_name: str = "user.events",
    transforms: list[dict[str, Any]] | None = None,
    sinks: list[dict[str, Any]] | None = None,
    batch_size: int = 50,
    max_concurrency: int = 2,
    idempotency_key_path: str = "event_id",
    schema_version: int | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "name": name,
        "source_topic": topic,
        "schema_name": schema_name,
        "schema_version": schema_version,
        "transforms": transforms or [],
        "sinks": sinks or [{"type": "sqlite_table", "table": "users_sink"}],
        "batch_size": batch_size,
        "max_concurrency": max_concurrency,
        "idempotency_key_path": idempotency_key_path,
    }
    response = await client.post("/api/pipelines", json=payload)
    assert response.status_code == 200, response.text
    return response.json()
