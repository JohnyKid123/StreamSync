"""Pipeline execution: ingest, batching, dedup, DLQ, checkpoints, and replay."""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import httpx
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from streamsync.config import Settings
from streamsync.metrics import metrics
from streamsync.models import (
    CheckpointRecord,
    DedupRecord,
    DLQRecord,
    PipelineRecord,
    TopicEvent,
    utcnow,
)
from streamsync.paths import get_path
from streamsync.schema_registry import (
    SchemaNotFoundError,
    SchemaValidationError,
    get_schema_version,
    validate_payload,
)
from streamsync.sinks import SinkError, build_sinks
from streamsync.transforms import FilterDrop, TransformError, apply_transforms


class EngineError(Exception):
    """Base pipeline engine error."""


class PipelineNotFoundError(EngineError):
    """Raised when a pipeline id does not exist."""


class PipelineConfigError(EngineError):
    """Raised when a pipeline definition is invalid."""


ALLOWED_TRANSFORMS = {
    "rename_fields",
    "drop_fields",
    "filter_expr",
    "mask_pii",
    "enrich_static",
    "type_cast",
}
ALLOWED_SINKS = {"sqlite_table", "jsonl_file", "webhook"}


def validate_pipeline_config(
    *,
    transforms: list[dict[str, Any]],
    sinks: list[dict[str, Any]],
    batch_size: int,
    max_concurrency: int,
) -> None:
    """Validate declarative pipeline configuration."""
    if batch_size < 1:
        raise PipelineConfigError("batch_size must be >= 1")
    if max_concurrency < 1:
        raise PipelineConfigError("max_concurrency must be >= 1")
    for stage in transforms:
        stage_type = stage.get("type")
        if stage_type not in ALLOWED_TRANSFORMS:
            raise PipelineConfigError(f"unsupported transform type: {stage_type}")
    if not sinks:
        raise PipelineConfigError("at least one sink is required")
    for sink in sinks:
        sink_type = sink.get("type")
        if sink_type not in ALLOWED_SINKS:
            raise PipelineConfigError(f"unsupported sink type: {sink_type}")
        if sink_type == "sqlite_table" and not sink.get("table"):
            raise PipelineConfigError("sqlite_table sink requires table")
        if sink_type == "jsonl_file" and not sink.get("path"):
            raise PipelineConfigError("jsonl_file sink requires path")
        if sink_type == "webhook" and (not sink.get("url") or not sink.get("secret")):
            raise PipelineConfigError("webhook sink requires url and secret")


async def get_pipeline(session: AsyncSession, pipeline_id: str) -> PipelineRecord:
    """Load a pipeline or raise PipelineNotFoundError."""
    pipeline = await session.get(PipelineRecord, pipeline_id)
    if pipeline is None:
        raise PipelineNotFoundError(f"pipeline '{pipeline_id}' not found")
    return pipeline


async def create_pipeline(
    session: AsyncSession,
    *,
    name: str,
    source_topic: str,
    schema_name: str,
    schema_version: int | None,
    transforms: list[dict[str, Any]],
    sinks: list[dict[str, Any]],
    batch_size: int,
    max_concurrency: int,
    idempotency_key_path: str,
    dedup_window_seconds: int,
) -> PipelineRecord:
    """Persist a new pipeline and its initial checkpoint."""
    validate_pipeline_config(
        transforms=transforms,
        sinks=sinks,
        batch_size=batch_size,
        max_concurrency=max_concurrency,
    )
    try:
        await get_schema_version(session, schema_name, schema_version)
    except SchemaNotFoundError as exc:
        raise PipelineConfigError(str(exc)) from exc

    pipeline = PipelineRecord(
        name=name,
        source_topic=source_topic,
        schema_name=schema_name,
        schema_version=schema_version,
        transforms=transforms,
        sinks=sinks,
        batch_size=batch_size,
        max_concurrency=max_concurrency,
        idempotency_key_path=idempotency_key_path,
        dedup_window_seconds=dedup_window_seconds,
    )
    session.add(pipeline)
    await session.flush()
    session.add(
        CheckpointRecord(pipeline_id=pipeline.id, topic=source_topic, offset=-1)
    )
    await session.flush()
    return pipeline


async def update_pipeline(
    session: AsyncSession,
    pipeline_id: str,
    updates: dict[str, Any],
) -> PipelineRecord:
    """Apply a partial pipeline update used for post-failure fixes."""
    pipeline = await get_pipeline(session, pipeline_id)
    for field in (
        "schema_name",
        "schema_version",
        "transforms",
        "sinks",
        "batch_size",
        "max_concurrency",
        "idempotency_key_path",
        "dedup_window_seconds",
    ):
        if field in updates and updates[field] is not None:
            setattr(pipeline, field, updates[field])
    validate_pipeline_config(
        transforms=pipeline.transforms,
        sinks=pipeline.sinks,
        batch_size=pipeline.batch_size,
        max_concurrency=pipeline.max_concurrency,
    )
    await get_schema_version(session, pipeline.schema_name, pipeline.schema_version)
    pipeline.updated_at = utcnow()
    await session.flush()
    return pipeline


async def next_topic_offset(session: AsyncSession, topic: str) -> int:
    """Return the next append offset for a topic."""
    result = await session.execute(
        select(func.max(TopicEvent.offset)).where(TopicEvent.topic == topic)
    )
    current = result.scalar_one()
    return 0 if current is None else int(current) + 1


async def ingest_events(
    session: AsyncSession,
    topic: str,
    events: list[dict[str, Any]],
) -> list[TopicEvent]:
    """Append one or more events to a topic log."""
    stored: list[TopicEvent] = []
    offset = await next_topic_offset(session, topic)
    for raw in events:
        payload = raw.get("payload")
        if not isinstance(payload, dict):
            raise EngineError("each event requires an object payload")
        event_id = str(raw.get("event_id") or uuid4())
        headers = raw.get("headers") if isinstance(raw.get("headers"), dict) else {}
        record = TopicEvent(
            topic=topic,
            offset=offset,
            event_id=event_id,
            payload=payload,
            headers=headers,
        )
        session.add(record)
        stored.append(record)
        offset += 1
        metrics.inc("ingested")
    await session.flush()
    return stored


async def get_checkpoint(session: AsyncSession, pipeline: PipelineRecord) -> CheckpointRecord:
    """Load or create the durable checkpoint for a pipeline."""
    result = await session.execute(
        select(CheckpointRecord).where(
            CheckpointRecord.pipeline_id == pipeline.id,
            CheckpointRecord.topic == pipeline.source_topic,
        )
    )
    checkpoint = result.scalar_one_or_none()
    if checkpoint is None:
        checkpoint = CheckpointRecord(
            pipeline_id=pipeline.id,
            topic=pipeline.source_topic,
            offset=-1,
        )
        session.add(checkpoint)
        await session.flush()
    return checkpoint


def resolve_idempotency_key(event: TopicEvent, path: str) -> str:
    """Resolve the idempotency key from event_id or a payload path."""
    if path in {"event_id", "$.event_id"}:
        return event.event_id
    cleaned = path[2:] if path.startswith("$.") else path
    if cleaned.startswith("payload."):
        cleaned = cleaned[len("payload.") :]
    value = get_path(event.payload, cleaned)
    if value is None:
        return event.event_id
    return str(value)


async def _purge_expired_dedup(
    session: AsyncSession,
    pipeline: PipelineRecord,
) -> None:
    cutoff = datetime.now(UTC) - timedelta(seconds=pipeline.dedup_window_seconds)
    result = await session.execute(
        select(DedupRecord).where(
            DedupRecord.pipeline_id == pipeline.id,
            DedupRecord.seen_at < cutoff,
        )
    )
    for row in result.scalars().all():
        await session.delete(row)


async def _claim_dedup_key(
    session: AsyncSession,
    pipeline: PipelineRecord,
    key: str,
) -> bool:
    """Return True if the key is new; False if it is a duplicate."""
    existing = await session.execute(
        select(DedupRecord).where(
            DedupRecord.pipeline_id == pipeline.id,
            DedupRecord.key == key,
        )
    )
    if existing.scalar_one_or_none() is not None:
        return False
    try:
        async with session.begin_nested():
            session.add(DedupRecord(pipeline_id=pipeline.id, key=key, seen_at=utcnow()))
            await session.flush()
    except IntegrityError:
        return False
    return True


async def _release_dedup_key(session: AsyncSession, pipeline_id: str, key: str) -> None:
    result = await session.execute(
        select(DedupRecord).where(
            DedupRecord.pipeline_id == pipeline_id,
            DedupRecord.key == key,
        )
    )
    row = result.scalar_one_or_none()
    if row is not None:
        await session.delete(row)
        await session.flush()


async def enqueue_dlq(
    session: AsyncSession,
    *,
    pipeline: PipelineRecord,
    event: TopicEvent,
    error_type: str,
    error_message: str,
    diagnostics: dict[str, Any],
) -> DLQRecord:
    """Persist a dead-letter record and bump DLQ metrics."""
    record = DLQRecord(
        pipeline_id=pipeline.id,
        event_id=event.event_id,
        topic=event.topic,
        offset=event.offset,
        payload=event.payload,
        headers=event.headers,
        error_type=error_type,
        error_message=error_message,
        diagnostics=diagnostics,
        status="pending",
    )
    session.add(record)
    await session.flush()
    metrics.inc("dlq_count")
    return record


async def process_event(
    session: AsyncSession,
    pipeline: PipelineRecord,
    event: TopicEvent,
    schema: dict[str, Any],
    settings: Settings,
    http_client: httpx.AsyncClient | None,
    db_lock: asyncio.Lock,
    *,
    record_dlq: bool = True,
) -> tuple[str, str, dict[str, Any]]:
    """Process a single event.

    Returns (outcome, error_message, diagnostics) where outcome is one of
    transformed, filtered, deduplicated, or dlq.
    """
    try:
        validate_payload(schema, event.payload)
    except SchemaValidationError as exc:
        diagnostics: dict[str, Any] = {"errors": exc.errors, "schema": pipeline.schema_name}
        if record_dlq:
            async with db_lock:
                await enqueue_dlq(
                    session,
                    pipeline=pipeline,
                    event=event,
                    error_type="schema_validation",
                    error_message=str(exc),
                    diagnostics=diagnostics,
                )
        return "dlq", str(exc), diagnostics

    try:
        transformed = apply_transforms(event.payload, pipeline.transforms)
    except FilterDrop:
        metrics.inc("filtered")
        return "filtered", "", {}
    except TransformError as exc:
        diagnostics = {
            "transforms": pipeline.transforms,
            "stage_count": len(pipeline.transforms),
        }
        if record_dlq:
            async with db_lock:
                await enqueue_dlq(
                    session,
                    pipeline=pipeline,
                    event=event,
                    error_type="transform",
                    error_message=str(exc),
                    diagnostics=diagnostics,
                )
        return "dlq", str(exc), diagnostics

    key = resolve_idempotency_key(event, pipeline.idempotency_key_path)
    async with db_lock:
        claimed = await _claim_dedup_key(session, pipeline, key)
        if not claimed:
            metrics.inc("deduplicated")
            return "deduplicated", "", {}

    try:
        sinks = build_sinks(
            pipeline.sinks,
            session=session,
            settings=settings,
            http_client=http_client,
        )
        for sink in sinks:
            if sink.__class__.__name__ == "SqliteTableSink":
                async with db_lock:
                    await sink.write(event.event_id, transformed)
            else:
                await sink.write(event.event_id, transformed)
            metrics.inc("sink_writes")
    except SinkError as exc:
        async with db_lock:
            await _release_dedup_key(session, pipeline.id, key)
            if record_dlq:
                await enqueue_dlq(
                    session,
                    pipeline=pipeline,
                    event=event,
                    error_type="sink",
                    error_message=str(exc),
                    diagnostics=exc.diagnostics,
                )
        return "dlq", str(exc), exc.diagnostics

    metrics.inc("transformed")
    return "transformed", "", {}


async def fetch_batch(
    session: AsyncSession,
    topic: str,
    after_offset: int,
    batch_size: int,
) -> list[TopicEvent]:
    """Read the next batch of topic events after a checkpoint."""
    stmt = (
        select(TopicEvent)
        .where(TopicEvent.topic == topic, TopicEvent.offset > after_offset)
        .order_by(TopicEvent.offset.asc())
        .limit(batch_size)
    )
    result = await session.execute(stmt)
    return list(result.scalars().all())


async def run_pipeline(
    session: AsyncSession,
    pipeline_id: str,
    settings: Settings,
    *,
    drain: bool = True,
    http_client: httpx.AsyncClient | None = None,
) -> dict[str, Any]:
    """Process available topic events for a pipeline, optionally draining the log."""
    pipeline = await get_pipeline(session, pipeline_id)
    version = await get_schema_version(session, pipeline.schema_name, pipeline.schema_version)
    checkpoint = await get_checkpoint(session, pipeline)
    await _purge_expired_dedup(session, pipeline)

    summary: dict[str, Any] = {
        "pipeline_id": pipeline.id,
        "batches": 0,
        "processed": 0,
        "transformed": 0,
        "filtered": 0,
        "deduplicated": 0,
        "dlq": 0,
        "checkpoint": checkpoint.offset,
    }

    while True:
        batch = await fetch_batch(
            session, pipeline.source_topic, checkpoint.offset, pipeline.batch_size
        )
        if not batch:
            break

        started = time.perf_counter()
        db_lock = asyncio.Lock()
        semaphore = asyncio.Semaphore(pipeline.max_concurrency)

        async def _run_one(
            item: TopicEvent,
            sem: asyncio.Semaphore = semaphore,
            lock: asyncio.Lock = db_lock,
        ) -> str:
            async with sem:
                outcome, _, _ = await process_event(
                    session,
                    pipeline,
                    item,
                    version.json_schema,
                    settings,
                    http_client,
                    lock,
                )
                return outcome

        outcomes = await asyncio.gather(*[_run_one(item) for item in batch])
        metrics.observe_batch_latency(time.perf_counter() - started)

        checkpoint.offset = batch[-1].offset
        checkpoint.updated_at = utcnow()
        await session.flush()

        summary["batches"] += 1
        summary["processed"] += len(batch)
        for outcome in outcomes:
            summary[outcome] = int(summary.get(outcome, 0)) + 1
        summary["checkpoint"] = checkpoint.offset

        if not drain:
            break

    return summary


async def list_dlq(
    session: AsyncSession,
    pipeline_id: str,
    *,
    status: str | None = "pending",
    limit: int = 100,
    offset: int = 0,
) -> list[DLQRecord]:
    """List DLQ records for a pipeline."""
    await get_pipeline(session, pipeline_id)
    stmt = select(DLQRecord).where(DLQRecord.pipeline_id == pipeline_id)
    if status:
        stmt = stmt.where(DLQRecord.status == status)
    stmt = stmt.order_by(DLQRecord.id.asc()).offset(offset).limit(limit)
    result = await session.execute(stmt)
    return list(result.scalars().all())


async def replay_dlq(
    session: AsyncSession,
    pipeline_id: str,
    settings: Settings,
    *,
    dlq_ids: list[int] | None = None,
    replay_all: bool = False,
    http_client: httpx.AsyncClient | None = None,
) -> dict[str, Any]:
    """Replay pending DLQ records through the current pipeline definition."""
    pipeline = await get_pipeline(session, pipeline_id)
    version = await get_schema_version(session, pipeline.schema_name, pipeline.schema_version)

    stmt = select(DLQRecord).where(
        DLQRecord.pipeline_id == pipeline_id,
        DLQRecord.status == "pending",
    )
    if not replay_all:
        if not dlq_ids:
            raise EngineError("provide dlq_ids or set all=true")
        stmt = stmt.where(DLQRecord.id.in_(dlq_ids))
    stmt = stmt.order_by(DLQRecord.id.asc())
    result = await session.execute(stmt)
    records = list(result.scalars().all())

    replayed = 0
    failed = 0
    db_lock = asyncio.Lock()
    for record in records:
        event = TopicEvent(
            topic=record.topic,
            offset=record.offset,
            event_id=record.event_id,
            payload=record.payload,
            headers=record.headers,
        )
        # Allow a previously claimed key to be retried after a sink failure.
        key = resolve_idempotency_key(event, pipeline.idempotency_key_path)
        await _release_dedup_key(session, pipeline.id, key)
        outcome, error_message, diagnostics = await process_event(
            session,
            pipeline,
            event,
            version.json_schema,
            settings,
            http_client,
            db_lock,
            record_dlq=False,
        )
        if outcome in {"transformed", "filtered", "deduplicated"}:
            record.status = "replayed"
            record.replayed_at = utcnow()
            replayed += 1
            metrics.inc("replayed")
            metrics.inc("dlq_count", -1)
        else:
            failed += 1
            record.error_message = error_message or record.error_message
            record.diagnostics = {
                **record.diagnostics,
                **diagnostics,
                "last_replay_error": error_message or outcome,
                "last_replay_at": utcnow().isoformat(),
            }
    await session.flush()
    return {
        "pipeline_id": pipeline_id,
        "attempted": len(records),
        "replayed": replayed,
        "failed": failed,
    }
