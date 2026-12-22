"""Pluggable pipeline sinks: sqlite_table, jsonl_file, and webhook."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from streamsync.config import Settings

TABLE_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class SinkError(Exception):
    """Raised when a sink cannot deliver an event after retries."""

    def __init__(self, message: str, diagnostics: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.diagnostics = diagnostics or {}


class Sink(Protocol):
    """Sink protocol implemented by all delivery backends."""

    async def write(self, event_id: str, payload: dict[str, Any]) -> None:
        """Deliver a single transformed event."""


def sign_payload(secret: str, body: bytes) -> str:
    """Return an HMAC-SHA256 hex digest for a webhook body."""
    return hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()


class SqliteTableSink:
    """Write transformed events into a named SQL table."""

    def __init__(self, session: AsyncSession, table: str) -> None:
        if not TABLE_NAME_RE.match(table):
            raise SinkError(f"invalid sqlite_table name: {table}")
        self._session = session
        self._table = table
        self._ensured = False

    async def _ensure_table(self) -> None:
        if self._ensured:
            return
        dialect = self._session.get_bind().dialect.name
        if dialect == "postgresql":
            id_col = "id SERIAL PRIMARY KEY"
        else:
            id_col = "id INTEGER PRIMARY KEY AUTOINCREMENT"
        await self._session.execute(
            text(
                f'CREATE TABLE IF NOT EXISTS "{self._table}" ('
                f"{id_col}, "
                "event_id VARCHAR(255) NOT NULL, "
                "payload TEXT NOT NULL, "
                "written_at VARCHAR(64) NOT NULL)"
            )
        )
        self._ensured = True

    async def write(self, event_id: str, payload: dict[str, Any]) -> None:
        await self._ensure_table()
        await self._session.execute(
            text(
                f'INSERT INTO "{self._table}" (event_id, payload, written_at) '
                "VALUES (:event_id, :payload, :written_at)"
            ),
            {
                "event_id": event_id,
                "payload": json.dumps(payload, separators=(",", ":"), sort_keys=True),
                "written_at": datetime.now(UTC).isoformat(),
            },
        )


class JsonlFileSink:
    """Append transformed events as JSON lines."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = asyncio.Lock()

    async def write(self, event_id: str, payload: dict[str, Any]) -> None:
        record = {
            "event_id": event_id,
            "payload": payload,
            "written_at": datetime.now(UTC).isoformat(),
        }
        line = json.dumps(record, separators=(",", ":"), sort_keys=True) + "\n"
        async with self._lock:
            await asyncio.to_thread(self._append, line)

    def _append(self, line: str) -> None:
        with self._path.open("a", encoding="utf-8") as handle:
            handle.write(line)


class WebhookSink:
    """POST transformed events with HMAC-SHA256 signatures and retries."""

    def __init__(
        self,
        url: str,
        secret: str,
        *,
        timeout: float,
        max_retries: int,
        backoff_seconds: float,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        if not url:
            raise SinkError("webhook sink requires a url")
        if not secret:
            raise SinkError("webhook sink requires a secret")
        self._url = url
        self._secret = secret
        self._timeout = timeout
        self._max_retries = max(0, max_retries)
        self._backoff = max(0.0, backoff_seconds)
        self._client = client
        self._owns_client = client is None

    async def write(self, event_id: str, payload: dict[str, Any]) -> None:
        body_obj = {"event_id": event_id, "payload": payload}
        body = json.dumps(body_obj, separators=(",", ":"), sort_keys=True).encode("utf-8")
        signature = sign_payload(self._secret, body)
        headers = {
            "Content-Type": "application/json",
            "X-StreamSync-Signature": f"sha256={signature}",
            "X-StreamSync-Event-Id": event_id,
        }
        client = self._client or httpx.AsyncClient(timeout=self._timeout)
        attempts = self._max_retries + 1
        last_error = "webhook delivery failed"
        diagnostics: dict[str, Any] = {"url": self._url, "attempts": []}
        try:
            for attempt in range(1, attempts + 1):
                try:
                    response = await client.post(self._url, content=body, headers=headers)
                    diagnostics["attempts"].append(
                        {"attempt": attempt, "status_code": response.status_code}
                    )
                    if 200 <= response.status_code < 300:
                        return
                    last_error = f"webhook returned HTTP {response.status_code}"
                    if response.status_code < 500 and response.status_code != 429:
                        break
                except httpx.HTTPError as exc:
                    last_error = f"webhook request failed: {exc}"
                    diagnostics["attempts"].append({"attempt": attempt, "error": str(exc)})
                if attempt < attempts:
                    await asyncio.sleep(self._backoff * (2 ** (attempt - 1)))
        finally:
            if self._owns_client:
                await client.aclose()
        raise SinkError(last_error, diagnostics)


def build_sinks(
    configs: list[dict[str, Any]],
    *,
    session: AsyncSession,
    settings: Settings,
    http_client: httpx.AsyncClient | None = None,
) -> list[Sink]:
    """Instantiate sink backends from pipeline configuration."""
    sinks: list[Sink] = []
    for config in configs:
        sink_type = config.get("type")
        if sink_type == "sqlite_table":
            table = str(config.get("table") or "")
            sinks.append(SqliteTableSink(session, table))
        elif sink_type == "jsonl_file":
            raw_path = config.get("path")
            if not raw_path:
                raise SinkError("jsonl_file sink requires a path")
            path = Path(str(raw_path))
            if not path.is_absolute():
                path = settings.data_dir / path
            sinks.append(JsonlFileSink(path))
        elif sink_type == "webhook":
            sinks.append(
                WebhookSink(
                    url=str(config.get("url") or ""),
                    secret=str(config.get("secret") or ""),
                    timeout=float(config.get("timeout", settings.webhook_timeout_seconds)),
                    max_retries=int(config.get("max_retries", settings.webhook_max_retries)),
                    backoff_seconds=float(
                        config.get("retry_backoff_seconds", settings.webhook_retry_backoff_seconds)
                    ),
                    client=http_client,
                )
            )
        else:
            raise SinkError(f"unknown sink type: {sink_type}")
    if not sinks:
        raise SinkError("pipeline must declare at least one sink")
    return sinks
