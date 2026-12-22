"""SQLAlchemy ORM models for StreamSync."""

from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from sqlalchemy import (
    JSON,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def utcnow() -> datetime:
    """Return a timezone-aware UTC timestamp."""
    return datetime.now(UTC)


class Base(DeclarativeBase):
    """Declarative base for all StreamSync tables."""


class SchemaRecord(Base):
    """Named schema family in the registry."""

    __tablename__ = "schemas"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(255), unique=True, nullable=False, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    versions: Mapped[list["SchemaVersionRecord"]] = relationship(
        back_populates="schema",
        cascade="all, delete-orphan",
        order_by="SchemaVersionRecord.version",
    )


class SchemaVersionRecord(Base):
    """Immutable JSON Schema version."""

    __tablename__ = "schema_versions"
    __table_args__ = (UniqueConstraint("schema_id", "version", name="uq_schema_version"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    schema_id: Mapped[int] = mapped_column(ForeignKey("schemas.id"), nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    json_schema: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    compatibility: Mapped[str] = mapped_column(String(32), nullable=False, default="BACKWARD")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    schema: Mapped[SchemaRecord] = relationship(back_populates="versions")


class TopicEvent(Base):
    """Append-only event stored on a topic."""

    __tablename__ = "topic_events"
    __table_args__ = (
        UniqueConstraint("topic", "offset", name="uq_topic_offset"),
        Index("ix_topic_events_topic_offset", "topic", "offset"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    topic: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    offset: Mapped[int] = mapped_column(Integer, nullable=False)
    event_id: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    headers: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    ingested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class PipelineRecord(Base):
    """Declarative ETL pipeline definition."""

    __tablename__ = "pipelines"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid4()))
    name: Mapped[str] = mapped_column(String(255), nullable=False, unique=True)
    source_topic: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    schema_name: Mapped[str] = mapped_column(String(255), nullable=False)
    schema_version: Mapped[int | None] = mapped_column(Integer, nullable=True)
    transforms: Mapped[list[dict[str, Any]]] = mapped_column(JSON, nullable=False, default=list)
    sinks: Mapped[list[dict[str, Any]]] = mapped_column(JSON, nullable=False, default=list)
    batch_size: Mapped[int] = mapped_column(Integer, nullable=False, default=100)
    max_concurrency: Mapped[int] = mapped_column(Integer, nullable=False, default=4)
    idempotency_key_path: Mapped[str] = mapped_column(
        String(255), nullable=False, default="event_id"
    )
    dedup_window_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=86_400)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, onupdate=utcnow
    )


class CheckpointRecord(Base):
    """Durable consumer offset for a pipeline."""

    __tablename__ = "checkpoints"
    __table_args__ = (UniqueConstraint("pipeline_id", "topic", name="uq_pipeline_topic"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id: Mapped[str] = mapped_column(ForeignKey("pipelines.id"), nullable=False, index=True)
    topic: Mapped[str] = mapped_column(String(255), nullable=False)
    offset: Mapped[int] = mapped_column(Integer, nullable=False, default=-1)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class DedupRecord(Base):
    """Idempotency key seen by a pipeline within the dedup window."""

    __tablename__ = "dedup_keys"
    __table_args__ = (UniqueConstraint("pipeline_id", "key", name="uq_pipeline_dedup_key"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id: Mapped[str] = mapped_column(ForeignKey("pipelines.id"), nullable=False, index=True)
    key: Mapped[str] = mapped_column(String(512), nullable=False)
    seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class DLQRecord(Base):
    """Dead-lettered event with diagnostics."""

    __tablename__ = "dlq_records"
    __table_args__ = (Index("ix_dlq_pipeline_status", "pipeline_id", "status"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_id: Mapped[str] = mapped_column(ForeignKey("pipelines.id"), nullable=False, index=True)
    event_id: Mapped[str] = mapped_column(String(255), nullable=False)
    topic: Mapped[str] = mapped_column(String(255), nullable=False)
    offset: Mapped[int] = mapped_column(Integer, nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    headers: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    error_type: Mapped[str] = mapped_column(String(64), nullable=False)
    error_message: Mapped[str] = mapped_column(Text, nullable=False)
    diagnostics: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    replayed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class MetricSample(Base):
    """Optional persisted latency sample (in-memory metrics are primary)."""

    __tablename__ = "metric_samples"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    value: Mapped[float] = mapped_column(Float, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
