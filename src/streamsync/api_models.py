"""Pydantic request and response models."""

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class SchemaVersionCreate(BaseModel):
    """Register a new JSON Schema version."""

    json_schema: dict[str, Any] = Field(alias="schema")
    compatibility: Literal["BACKWARD", "FORWARD", "NONE"] = "BACKWARD"

    model_config = ConfigDict(populate_by_name=True)


class SchemaVersionOut(BaseModel):
    """Schema version returned by the API."""

    name: str
    version: int
    json_schema: dict[str, Any] = Field(serialization_alias="schema")
    compatibility: str
    created_at: datetime

    model_config = ConfigDict(from_attributes=True, populate_by_name=True)


class SchemaOut(BaseModel):
    """Schema family with versions."""

    name: str
    versions: list[SchemaVersionOut]


class EventIn(BaseModel):
    """Single ingest event."""

    event_id: str | None = None
    payload: dict[str, Any]
    headers: dict[str, Any] = Field(default_factory=dict)


class BatchIngestRequest(BaseModel):
    """Batch ingest wrapper."""

    events: list[EventIn]


class IngestResponse(BaseModel):
    """Ingest acknowledgement."""

    topic: str
    accepted: int
    offsets: list[int]
    event_ids: list[str]


class TransformStage(BaseModel):
    """Loose transform stage; engine validates type-specific fields."""

    model_config = ConfigDict(extra="allow")

    type: str


class SinkConfig(BaseModel):
    """Loose sink config; engine validates type-specific fields."""

    model_config = ConfigDict(extra="allow")

    type: str


class PipelineCreate(BaseModel):
    """Create a declarative ETL pipeline."""

    name: str
    source_topic: str
    schema_name: str
    schema_version: int | None = None
    transforms: list[dict[str, Any]] = Field(default_factory=list)
    sinks: list[dict[str, Any]]
    batch_size: int = 100
    max_concurrency: int = 4
    idempotency_key_path: str = "event_id"
    dedup_window_seconds: int = 86_400

    @field_validator("batch_size", "max_concurrency", "dedup_window_seconds")
    @classmethod
    def _positive(cls, value: int) -> int:
        if value < 1:
            raise ValueError("must be >= 1")
        return value


class PipelineUpdate(BaseModel):
    """Partial pipeline update used to fix schemas or transforms before replay."""

    schema_name: str | None = None
    schema_version: int | None = None
    transforms: list[dict[str, Any]] | None = None
    sinks: list[dict[str, Any]] | None = None
    batch_size: int | None = None
    max_concurrency: int | None = None
    idempotency_key_path: str | None = None
    dedup_window_seconds: int | None = None


class PipelineOut(BaseModel):
    """Pipeline definition returned by the API."""

    id: str
    name: str
    source_topic: str
    schema_name: str
    schema_version: int | None
    transforms: list[dict[str, Any]]
    sinks: list[dict[str, Any]]
    batch_size: int
    max_concurrency: int
    idempotency_key_path: str
    dedup_window_seconds: int
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)


class PipelineRunRequest(BaseModel):
    """Trigger a pipeline drain or a single batch."""

    drain: bool = True


class PipelineRunResponse(BaseModel):
    """Pipeline run summary."""

    pipeline_id: str
    batches: int
    processed: int
    transformed: int
    filtered: int
    deduplicated: int
    dlq: int
    checkpoint: int


class CheckpointOut(BaseModel):
    """Durable consumer offset."""

    pipeline_id: str
    topic: str
    offset: int
    updated_at: datetime

    model_config = ConfigDict(from_attributes=True)


class DLQOut(BaseModel):
    """Dead-letter queue record."""

    id: int
    pipeline_id: str
    event_id: str
    topic: str
    offset: int
    payload: dict[str, Any]
    headers: dict[str, Any]
    error_type: str
    error_message: str
    diagnostics: dict[str, Any]
    status: str
    created_at: datetime
    replayed_at: datetime | None

    model_config = ConfigDict(from_attributes=True)


class DLQReplayRequest(BaseModel):
    """Replay selected or all pending DLQ records."""

    dlq_ids: list[int] | None = None
    all: bool = False


class DLQReplayResponse(BaseModel):
    """Replay summary."""

    pipeline_id: str
    attempted: int
    replayed: int
    failed: int


class HealthResponse(BaseModel):
    """Liveness payload."""

    status: str
    service: str
