"""HTTP integration tests for ingest, pipelines, DLQ, checkpoints, and metrics."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from httpx import AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from streamsync.config import Settings
from tests.conftest import USER_SCHEMA_V1, USER_SCHEMA_V2_BACKWARD, create_pipeline, register_schema

ACTIVE_USER = {
    "user_id": "u1",
    "email": "alex@example.com",
    "status": "active",
    "age": 30,
    "ssn": "123-45-6789",
}


async def _sink_rows(settings: Settings, table: str) -> list[dict[str, Any]]:
    engine = create_async_engine(settings.database_url)
    async with engine.connect() as conn:
        result = await conn.execute(text(f'SELECT event_id, payload FROM "{table}" ORDER BY id'))
        rows = [{"event_id": row[0], "payload": json.loads(row[1])} for row in result]
    await engine.dispose()
    return rows


async def test_health(client: AsyncClient) -> None:
    response = await client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


async def test_openapi_available(client: AsyncClient) -> None:
    response = await client.get("/openapi.json")
    assert response.status_code == 200
    paths = response.json()["paths"]
    assert "/api/topics/{topic}/events" in paths
    assert "/api/pipelines/{pipeline_id}/dlq/replay" in paths
    docs = await client.get("/docs")
    assert docs.status_code == 200


async def test_ingest_single_event(client: AsyncClient) -> None:
    response = await client.post(
        "/api/topics/users/events",
        json={"event_id": "e1", "payload": ACTIVE_USER},
    )
    assert response.status_code == 200
    body = response.json()
    assert body["accepted"] == 1
    assert body["offsets"] == [0]
    assert body["event_ids"] == ["e1"]


async def test_ingest_batch_events(client: AsyncClient) -> None:
    response = await client.post(
        "/api/topics/users/events",
        json={
            "events": [
                {"event_id": "e1", "payload": ACTIVE_USER},
                {"event_id": "e2", "payload": {**ACTIVE_USER, "user_id": "u2"}},
            ]
        },
    )
    assert response.status_code == 200
    assert response.json()["offsets"] == [0, 1]


async def test_ingest_list_body(client: AsyncClient) -> None:
    response = await client.post(
        "/api/topics/users/events",
        json=[{"event_id": "e1", "payload": ACTIVE_USER}],
    )
    assert response.status_code == 200
    assert response.json()["accepted"] == 1


async def test_ingest_rejects_missing_payload(client: AsyncClient) -> None:
    response = await client.post("/api/topics/users/events", json={"event_id": "e1"})
    assert response.status_code == 400


async def test_create_pipeline_requires_schema(client: AsyncClient) -> None:
    response = await client.post(
        "/api/pipelines",
        json={
            "name": "missing-schema",
            "source_topic": "users",
            "schema_name": "does.not.exist",
            "sinks": [{"type": "sqlite_table", "table": "t"}],
        },
    )
    assert response.status_code == 400


async def test_create_pipeline_rejects_unknown_sink(client: AsyncClient) -> None:
    await register_schema(client)
    response = await client.post(
        "/api/pipelines",
        json={
            "name": "bad-sink",
            "source_topic": "users",
            "schema_name": "user.events",
            "sinks": [{"type": "kafka"}],
        },
    )
    assert response.status_code == 400


async def test_pipeline_happy_path_sqlite_sink(
    client: AsyncClient, app_settings: Settings
) -> None:
    await register_schema(client)
    pipeline = await create_pipeline(
        client,
        transforms=[
            {"type": "mask_pii", "fields": ["email", "ssn"], "strategy": "redact"},
            {"type": "enrich_static", "fields": {"source": "streamsync"}},
        ],
    )
    await client.post(
        "/api/topics/users/events",
        json={"event_id": "e1", "payload": ACTIVE_USER},
    )
    run = await client.post(f"/api/pipelines/{pipeline['id']}/run")
    assert run.status_code == 200
    summary = run.json()
    assert summary["transformed"] == 1
    assert summary["checkpoint"] == 0
    rows = await _sink_rows(app_settings, "users_sink")
    assert len(rows) == 1
    assert rows[0]["payload"]["email"] == "***"
    assert rows[0]["payload"]["source"] == "streamsync"


async def test_schema_validation_failure_goes_to_dlq(client: AsyncClient) -> None:
    await register_schema(client)
    pipeline = await create_pipeline(client)
    await client.post(
        "/api/topics/users/events",
        json={"event_id": "bad", "payload": {"user_id": "u1"}},
    )
    run = await client.post(f"/api/pipelines/{pipeline['id']}/run")
    assert run.json()["dlq"] == 1
    dlq = await client.get(f"/api/pipelines/{pipeline['id']}/dlq")
    assert dlq.status_code == 200
    records = dlq.json()
    assert len(records) == 1
    assert records[0]["error_type"] == "schema_validation"
    assert records[0]["event_id"] == "bad"


async def test_transform_error_goes_to_dlq(client: AsyncClient) -> None:
    await register_schema(client)
    pipeline = await create_pipeline(
        client,
        transforms=[{"type": "type_cast", "casts": {"email": "int"}}],
    )
    await client.post(
        "/api/topics/users/events",
        json={"event_id": "e1", "payload": ACTIVE_USER},
    )
    run = await client.post(f"/api/pipelines/{pipeline['id']}/run")
    assert run.json()["dlq"] == 1
    records = (await client.get(f"/api/pipelines/{pipeline['id']}/dlq")).json()
    assert records[0]["error_type"] == "transform"


async def test_filter_drops_event_without_dlq(
    client: AsyncClient, app_settings: Settings
) -> None:
    await register_schema(client)
    pipeline = await create_pipeline(
        client,
        transforms=[{"type": "filter_expr", "expr": "status == 'active'"}],
    )
    await client.post(
        "/api/topics/users/events",
        json={
            "events": [
                {"event_id": "keep", "payload": ACTIVE_USER},
                {
                    "event_id": "drop",
                    "payload": {**ACTIVE_USER, "user_id": "u2", "status": "inactive"},
                },
            ]
        },
    )
    run = await client.post(f"/api/pipelines/{pipeline['id']}/run")
    summary = run.json()
    assert summary["transformed"] == 1
    assert summary["filtered"] == 1
    assert summary["dlq"] == 0
    rows = await _sink_rows(app_settings, "users_sink")
    assert [row["event_id"] for row in rows] == ["keep"]


async def test_idempotent_dedup_skips_duplicate_event_id(
    client: AsyncClient, app_settings: Settings
) -> None:
    await register_schema(client)
    pipeline = await create_pipeline(client)
    await client.post(
        "/api/topics/users/events",
        json={
            "events": [
                {"event_id": "dup", "payload": ACTIVE_USER},
                {"event_id": "dup", "payload": ACTIVE_USER},
            ]
        },
    )
    run = await client.post(f"/api/pipelines/{pipeline['id']}/run")
    summary = run.json()
    assert summary["transformed"] == 1
    assert summary["deduplicated"] == 1
    rows = await _sink_rows(app_settings, "users_sink")
    assert len(rows) == 1


async def test_dedup_custom_idempotency_key_path(
    client: AsyncClient, app_settings: Settings
) -> None:
    await register_schema(client)
    pipeline = await create_pipeline(client, idempotency_key_path="user_id")
    await client.post(
        "/api/topics/users/events",
        json={
            "events": [
                {"event_id": "e1", "payload": ACTIVE_USER},
                {"event_id": "e2", "payload": ACTIVE_USER},
            ]
        },
    )
    run = await client.post(f"/api/pipelines/{pipeline['id']}/run")
    assert run.json()["deduplicated"] == 1
    rows = await _sink_rows(app_settings, "users_sink")
    assert len(rows) == 1


async def test_checkpoint_advances_and_is_readable(client: AsyncClient) -> None:
    await register_schema(client)
    pipeline = await create_pipeline(client, batch_size=1)
    initial = await client.get(f"/api/pipelines/{pipeline['id']}/checkpoints")
    assert initial.json()["offset"] == -1
    await client.post(
        "/api/topics/users/events",
        json={
            "events": [
                {"event_id": "e1", "payload": ACTIVE_USER},
                {"event_id": "e2", "payload": {**ACTIVE_USER, "user_id": "u2"}},
            ]
        },
    )
    first = await client.post(
        f"/api/pipelines/{pipeline['id']}/run",
        json={"drain": False},
    )
    assert first.json()["processed"] == 1
    assert first.json()["checkpoint"] == 0
    second = await client.post(f"/api/pipelines/{pipeline['id']}/run")
    assert second.json()["checkpoint"] == 1
    checkpoint = await client.get(f"/api/pipelines/{pipeline['id']}/checkpoints")
    assert checkpoint.json()["offset"] == 1


async def test_checkpoint_advances_after_dlq(client: AsyncClient) -> None:
    await register_schema(client)
    pipeline = await create_pipeline(client)
    await client.post(
        "/api/topics/users/events",
        json={"event_id": "bad", "payload": {"nope": True}},
    )
    await client.post(f"/api/pipelines/{pipeline['id']}/run")
    checkpoint = await client.get(f"/api/pipelines/{pipeline['id']}/checkpoints")
    assert checkpoint.json()["offset"] == 0
    rerun = await client.post(f"/api/pipelines/{pipeline['id']}/run")
    assert rerun.json()["processed"] == 0


async def test_batch_size_limits_single_run(client: AsyncClient) -> None:
    await register_schema(client)
    pipeline = await create_pipeline(client, batch_size=2)
    events = [
        {"event_id": f"e{i}", "payload": {**ACTIVE_USER, "user_id": f"u{i}"}} for i in range(5)
    ]
    await client.post("/api/topics/users/events", json={"events": events})
    run = await client.post(
        f"/api/pipelines/{pipeline['id']}/run",
        json={"drain": False},
    )
    assert run.json()["processed"] == 2
    assert run.json()["batches"] == 1
    assert run.json()["checkpoint"] == 1


async def test_dlq_replay_after_schema_fix(
    client: AsyncClient, app_settings: Settings
) -> None:
    strict = {
        "type": "object",
        "additionalProperties": False,
        "required": ["user_id", "email", "status", "country"],
        "properties": {
            **USER_SCHEMA_V1["properties"],
            "country": {"type": "string"},
        },
    }
    await register_schema(client, schema=strict)
    pipeline = await create_pipeline(client, schema_version=1)
    await client.post(
        "/api/topics/users/events",
        json={"event_id": "e1", "payload": ACTIVE_USER},
    )
    run = await client.post(f"/api/pipelines/{pipeline['id']}/run")
    assert run.json()["dlq"] == 1

    relaxed = {
        "type": "object",
        "additionalProperties": False,
        "required": ["user_id", "email", "status"],
        "properties": {
            **USER_SCHEMA_V1["properties"],
            "country": {"type": "string"},
        },
    }
    evolved = await client.post(
        "/api/schemas/user.events/versions",
        json={"schema": relaxed, "compatibility": "BACKWARD"},
    )
    assert evolved.status_code == 200
    patched = await client.patch(
        f"/api/pipelines/{pipeline['id']}",
        json={"schema_version": 2},
    )
    assert patched.status_code == 200

    dlq = (await client.get(f"/api/pipelines/{pipeline['id']}/dlq")).json()
    replay = await client.post(
        f"/api/pipelines/{pipeline['id']}/dlq/replay",
        json={"dlq_ids": [dlq[0]["id"]]},
    )
    assert replay.status_code == 200
    assert replay.json()["replayed"] == 1
    pending = (await client.get(f"/api/pipelines/{pipeline['id']}/dlq")).json()
    assert pending == []
    rows = await _sink_rows(app_settings, "users_sink")
    assert len(rows) == 1


async def test_dlq_bulk_replay(client: AsyncClient, app_settings: Settings) -> None:
    schema = {
        **USER_SCHEMA_V1,
        "properties": {
            **USER_SCHEMA_V1["properties"],
            "age": {"type": ["integer", "string"]},
        },
    }
    await register_schema(client, schema=schema)
    pipeline = await create_pipeline(
        client,
        transforms=[{"type": "type_cast", "casts": {"age": "int"}}],
    )
    await client.post(
        "/api/topics/users/events",
        json={
            "events": [
                {"event_id": "e1", "payload": {**ACTIVE_USER, "age": "nope"}},
                {
                    "event_id": "e2",
                    "payload": {**ACTIVE_USER, "user_id": "u2", "age": "still-bad"},
                },
            ]
        },
    )
    await client.post(f"/api/pipelines/{pipeline['id']}/run")
    pending = (await client.get(f"/api/pipelines/{pipeline['id']}/dlq")).json()
    assert len(pending) == 2

    await client.patch(
        f"/api/pipelines/{pipeline['id']}",
        json={"transforms": []},
    )
    replay = await client.post(
        f"/api/pipelines/{pipeline['id']}/dlq/replay",
        json={"all": True},
    )
    assert replay.json()["replayed"] == 2
    rows = await _sink_rows(app_settings, "users_sink")
    assert len(rows) == 2


async def test_jsonl_file_sink(client: AsyncClient, app_settings: Settings) -> None:
    await register_schema(client)
    path = "out/users.jsonl"
    pipeline = await create_pipeline(
        client,
        sinks=[{"type": "jsonl_file", "path": path}],
    )
    await client.post(
        "/api/topics/users/events",
        json={"event_id": "e1", "payload": ACTIVE_USER},
    )
    run = await client.post(f"/api/pipelines/{pipeline['id']}/run")
    assert run.json()["transformed"] == 1
    output = Path(app_settings.data_dir) / path
    lines = output.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1
    record = json.loads(lines[0])
    assert record["event_id"] == "e1"
    assert record["payload"]["user_id"] == "u1"


async def test_metrics_prometheus_format(client: AsyncClient) -> None:
    await register_schema(client)
    pipeline = await create_pipeline(client)
    await client.post(
        "/api/topics/users/events",
        json={"event_id": "e1", "payload": ACTIVE_USER},
    )
    await client.post(f"/api/pipelines/{pipeline['id']}/run")
    response = await client.get("/metrics")
    assert response.status_code == 200
    text = response.text
    assert "streamsync_ingested_total" in text
    assert "streamsync_transformed_total" in text
    assert "streamsync_deduplicated_total" in text
    assert "streamsync_dlq_count" in text
    assert "streamsync_sink_writes_total" in text
    assert "streamsync_batch_latency" in text
    assert "streamsync_ingested_total 1" in text
    assert "streamsync_transformed_total 1" in text


async def test_metrics_count_dedup_and_dlq(client: AsyncClient) -> None:
    await register_schema(client)
    pipeline = await create_pipeline(client)
    await client.post(
        "/api/topics/users/events",
        json={
            "events": [
                {"event_id": "dup", "payload": ACTIVE_USER},
                {"event_id": "dup", "payload": ACTIVE_USER},
                {"event_id": "bad", "payload": {"x": 1}},
            ]
        },
    )
    await client.post(f"/api/pipelines/{pipeline['id']}/run")
    text = (await client.get("/metrics")).text
    assert "streamsync_deduplicated_total 1" in text
    assert "streamsync_dlq_count 1" in text


async def test_run_missing_pipeline_404(client: AsyncClient) -> None:
    response = await client.post("/api/pipelines/does-not-exist/run")
    assert response.status_code == 404


async def test_empty_pipeline_run(client: AsyncClient) -> None:
    await register_schema(client)
    pipeline = await create_pipeline(client)
    run = await client.post(f"/api/pipelines/{pipeline['id']}/run")
    assert run.json()["processed"] == 0
    assert run.json()["checkpoint"] == -1


async def test_get_pipeline(client: AsyncClient) -> None:
    await register_schema(client)
    pipeline = await create_pipeline(client)
    response = await client.get(f"/api/pipelines/{pipeline['id']}")
    assert response.status_code == 200
    assert response.json()["name"] == "users-etl"


async def test_replay_requires_ids_or_all(client: AsyncClient) -> None:
    await register_schema(client)
    pipeline = await create_pipeline(client)
    response = await client.post(
        f"/api/pipelines/{pipeline['id']}/dlq/replay",
        json={},
    )
    assert response.status_code == 400


async def test_full_http_flow_with_compat_evolution(
    client: AsyncClient, app_settings: Settings
) -> None:
    await register_schema(client)
    evolved = await client.post(
        "/api/schemas/user.events/versions",
        json={"schema": USER_SCHEMA_V2_BACKWARD, "compatibility": "BACKWARD"},
    )
    assert evolved.status_code == 200
    pipeline = await create_pipeline(
        client,
        transforms=[
            {"type": "rename_fields", "mapping": {"user_id": "id"}},
            {"type": "drop_fields", "fields": ["ssn"]},
            {"type": "mask_pii", "fields": ["email"], "strategy": "partial"},
        ],
    )
    ingest = await client.post(
        "/api/topics/users/events",
        json={"event_id": "flow-1", "payload": {**ACTIVE_USER, "country": "US"}},
    )
    assert ingest.status_code == 200
    run = await client.post(f"/api/pipelines/{pipeline['id']}/run")
    assert run.json()["transformed"] == 1
    rows = await _sink_rows(app_settings, "users_sink")
    assert rows[0]["payload"]["id"] == "u1"
    assert "ssn" not in rows[0]["payload"]
    assert rows[0]["payload"]["email"].endswith(".com")
