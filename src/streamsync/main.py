"""FastAPI application factory and HTTP routes."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import PlainTextResponse
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from streamsync.api_models import (
    BatchIngestRequest,
    CheckpointOut,
    DLQOut,
    DLQReplayRequest,
    DLQReplayResponse,
    EventIn,
    HealthResponse,
    IngestResponse,
    PipelineCreate,
    PipelineOut,
    PipelineRunRequest,
    PipelineRunResponse,
    PipelineUpdate,
    SchemaOut,
    SchemaVersionCreate,
    SchemaVersionOut,
)
from streamsync.config import Settings, get_settings
from streamsync.db import create_engine, create_session_factory, init_db
from streamsync.engine import (
    EngineError,
    PipelineConfigError,
    PipelineNotFoundError,
    create_pipeline,
    get_checkpoint,
    get_pipeline,
    ingest_events,
    list_dlq,
    replay_dlq,
    run_pipeline,
    update_pipeline,
)
from streamsync.metrics import metrics
from streamsync.models import SchemaRecord
from streamsync.schema_registry import (
    SchemaCompatibilityError,
    SchemaNotFoundError,
    SchemaRegistryError,
    get_schema_record,
    list_schemas,
    register_schema_version,
)


def create_app(
    settings: Settings | None = None,
    *,
    database_url: str | None = None,
) -> FastAPI:
    """Build a FastAPI app with optional settings overrides for tests."""
    resolved = settings or get_settings()
    if database_url is not None:
        resolved = resolved.model_copy(update={"database_url": database_url})

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        engine = create_engine(resolved.database_url)
        factory = create_session_factory(engine)
        await init_db(engine)
        resolved.data_dir.mkdir(parents=True, exist_ok=True)
        app.state.settings = resolved
        app.state.engine = engine
        app.state.session_factory = factory
        try:
            yield
        finally:
            await engine.dispose()

    app = FastAPI(
        title=resolved.app_name,
        description=(
            "Schema-validated event-streaming ETL and DLQ pipeline engine with a "
            "versioned JSON Schema registry, idempotent processing, and Prometheus metrics."
        ),
        version="1.0.0",
        lifespan=lifespan,
    )

    async def get_session(request: Request) -> AsyncIterator[AsyncSession]:
        factory: async_sessionmaker[AsyncSession] = request.app.state.session_factory
        session = factory()
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()

    def get_app_settings(request: Request) -> Settings:
        return request.app.state.settings  # type: ignore[no-any-return]

    @app.get("/health", response_model=HealthResponse, tags=["ops"])
    async def health(session: AsyncSession = Depends(get_session)) -> HealthResponse:
        await session.execute(text("SELECT 1"))
        return HealthResponse(status="ok", service=resolved.app_name)

    @app.get("/metrics", tags=["ops"])
    async def prometheus_metrics() -> PlainTextResponse:
        return PlainTextResponse(
            metrics.render_prometheus(),
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )

    @app.post(
        "/api/schemas/{name}/versions",
        response_model=SchemaVersionOut,
        tags=["schemas"],
    )
    async def create_schema_version(
        name: str,
        body: SchemaVersionCreate,
        session: AsyncSession = Depends(get_session),
    ) -> SchemaVersionOut:
        try:
            version = await register_schema_version(
                session,
                name,
                body.json_schema,
                body.compatibility,
            )
        except SchemaCompatibilityError as exc:
            raise HTTPException(
                status_code=409,
                detail={"message": str(exc), "reasons": exc.reasons},
            ) from exc
        except SchemaRegistryError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return SchemaVersionOut(
            name=name,
            version=version.version,
            json_schema=version.json_schema,
            compatibility=version.compatibility,
            created_at=version.created_at,
        )

    @app.get("/api/schemas", response_model=list[SchemaOut], tags=["schemas"])
    async def get_schemas(session: AsyncSession = Depends(get_session)) -> list[SchemaOut]:
        records = await list_schemas(session)
        return [_schema_out(record) for record in records]

    @app.get("/api/schemas/{name}", response_model=SchemaOut, tags=["schemas"])
    async def get_schema(name: str, session: AsyncSession = Depends(get_session)) -> SchemaOut:
        try:
            record = await get_schema_record(session, name)
        except SchemaNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return _schema_out(record)

    @app.post("/api/topics/{topic}/events", response_model=IngestResponse, tags=["ingest"])
    async def ingest_topic_events(
        topic: str,
        request: Request,
        session: AsyncSession = Depends(get_session),
    ) -> IngestResponse:
        payload = await request.json()
        events = _parse_ingest_body(payload)
        try:
            stored = await ingest_events(session, topic, events)
        except EngineError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return IngestResponse(
            topic=topic,
            accepted=len(stored),
            offsets=[item.offset for item in stored],
            event_ids=[item.event_id for item in stored],
        )

    @app.post("/api/pipelines", response_model=PipelineOut, tags=["pipelines"])
    async def create_pipeline_route(
        body: PipelineCreate,
        session: AsyncSession = Depends(get_session),
        settings: Settings = Depends(get_app_settings),
    ) -> PipelineOut:
        try:
            pipeline = await create_pipeline(
                session,
                name=body.name,
                source_topic=body.source_topic,
                schema_name=body.schema_name,
                schema_version=body.schema_version,
                transforms=body.transforms,
                sinks=body.sinks,
                batch_size=body.batch_size or settings.default_batch_size,
                max_concurrency=body.max_concurrency or settings.default_max_concurrency,
                idempotency_key_path=body.idempotency_key_path,
                dedup_window_seconds=body.dedup_window_seconds
                or settings.default_dedup_window_seconds,
            )
        except PipelineConfigError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except SchemaNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return PipelineOut.model_validate(pipeline)

    @app.get("/api/pipelines/{pipeline_id}", response_model=PipelineOut, tags=["pipelines"])
    async def get_pipeline_route(
        pipeline_id: str,
        session: AsyncSession = Depends(get_session),
    ) -> PipelineOut:
        try:
            pipeline = await get_pipeline(session, pipeline_id)
        except PipelineNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return PipelineOut.model_validate(pipeline)

    @app.patch("/api/pipelines/{pipeline_id}", response_model=PipelineOut, tags=["pipelines"])
    async def patch_pipeline_route(
        pipeline_id: str,
        body: PipelineUpdate,
        session: AsyncSession = Depends(get_session),
    ) -> PipelineOut:
        try:
            pipeline = await update_pipeline(
                session,
                pipeline_id,
                body.model_dump(exclude_unset=True),
            )
        except PipelineNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (PipelineConfigError, SchemaNotFoundError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return PipelineOut.model_validate(pipeline)

    @app.post(
        "/api/pipelines/{pipeline_id}/run",
        response_model=PipelineRunResponse,
        tags=["pipelines"],
    )
    async def run_pipeline_route(
        pipeline_id: str,
        body: PipelineRunRequest | None = None,
        session: AsyncSession = Depends(get_session),
        settings: Settings = Depends(get_app_settings),
    ) -> PipelineRunResponse:
        drain = True if body is None else body.drain
        try:
            summary = await run_pipeline(session, pipeline_id, settings, drain=drain)
        except PipelineNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except SchemaNotFoundError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return PipelineRunResponse.model_validate(summary)

    @app.get(
        "/api/pipelines/{pipeline_id}/checkpoints",
        response_model=CheckpointOut,
        tags=["pipelines"],
    )
    async def get_checkpoints_route(
        pipeline_id: str,
        session: AsyncSession = Depends(get_session),
    ) -> CheckpointOut:
        try:
            pipeline = await get_pipeline(session, pipeline_id)
            checkpoint = await get_checkpoint(session, pipeline)
        except PipelineNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return CheckpointOut.model_validate(checkpoint)

    @app.get(
        "/api/pipelines/{pipeline_id}/dlq",
        response_model=list[DLQOut],
        tags=["dlq"],
    )
    async def get_dlq_route(
        pipeline_id: str,
        status: str | None = Query(default="pending"),
        limit: int = Query(default=100, ge=1, le=1000),
        offset: int = Query(default=0, ge=0),
        session: AsyncSession = Depends(get_session),
    ) -> list[DLQOut]:
        try:
            records = await list_dlq(
                session, pipeline_id, status=status, limit=limit, offset=offset
            )
        except PipelineNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return [DLQOut.model_validate(record) for record in records]

    @app.post(
        "/api/pipelines/{pipeline_id}/dlq/replay",
        response_model=DLQReplayResponse,
        tags=["dlq"],
    )
    async def replay_dlq_route(
        pipeline_id: str,
        body: DLQReplayRequest,
        session: AsyncSession = Depends(get_session),
        settings: Settings = Depends(get_app_settings),
    ) -> DLQReplayResponse:
        try:
            summary = await replay_dlq(
                session,
                pipeline_id,
                settings,
                dlq_ids=body.dlq_ids,
                replay_all=body.all,
            )
        except PipelineNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except EngineError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return DLQReplayResponse.model_validate(summary)

    @app.get("/", include_in_schema=False)
    async def root() -> dict[str, str]:
        return {"service": resolved.app_name, "docs": "/docs"}

    return app


def _schema_out(record: SchemaRecord) -> SchemaOut:
    versions = [
        SchemaVersionOut(
            name=record.name,
            version=item.version,
            json_schema=item.json_schema,
            compatibility=item.compatibility,
            created_at=item.created_at,
        )
        for item in record.versions
    ]
    return SchemaOut(name=record.name, versions=versions)


def _parse_ingest_body(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        events = [EventIn.model_validate(item).model_dump() for item in payload]
    elif isinstance(payload, dict) and "events" in payload:
        batch = BatchIngestRequest.model_validate(payload)
        events = [item.model_dump() for item in batch.events]
    elif isinstance(payload, dict) and "payload" in payload:
        events = [EventIn.model_validate(payload).model_dump()]
    else:
        raise HTTPException(
            status_code=400,
            detail="body must be an event, an event list, or {events: [...]}",
        )
    if not events:
        raise HTTPException(status_code=400, detail="at least one event is required")
    return events


app = create_app()


def run() -> None:
    """CLI entrypoint for uvicorn."""
    settings = get_settings()
    uvicorn.run(
        "streamsync.main:app",
        host=settings.host,
        port=settings.port,
        reload=False,
    )
