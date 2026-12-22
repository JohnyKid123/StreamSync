"""Webhook HMAC, retry, and sink failure tests."""

from __future__ import annotations

import hashlib
import hmac
import json
from collections.abc import AsyncIterator
from typing import Any

import pytest
from fastapi import FastAPI, Request, Response
from httpx import ASGITransport, AsyncClient

from streamsync.config import Settings
from streamsync.sinks import SinkError, WebhookSink, sign_payload
from tests.conftest import create_pipeline, register_schema

ACTIVE_USER = {
    "user_id": "u1",
    "email": "alex@example.com",
    "status": "active",
}


def test_sign_payload_hmac_sha256() -> None:
    body = b'{"event_id":"e1"}'
    expected = hmac.new(b"secret", body, hashlib.sha256).hexdigest()
    assert sign_payload("secret", body) == expected


@pytest.fixture
def webhook_app() -> FastAPI:
    app = FastAPI()
    app.state.received = []
    app.state.fail_times = 0
    app.state.secret = "topsecret"

    @app.post("/hook")
    async def hook(request: Request) -> Response:
        body = await request.body()
        signature = request.headers.get("X-StreamSync-Signature", "")
        expected = "sha256=" + sign_payload(app.state.secret, body)
        if signature != expected:
            return Response(status_code=401, content="bad signature")
        if app.state.fail_times > 0:
            app.state.fail_times -= 1
            return Response(status_code=503, content="try later")
        app.state.received.append(json.loads(body))
        return Response(status_code=204)

    return app


@pytest.fixture
async def webhook_client(webhook_app: FastAPI) -> AsyncIterator[AsyncClient]:
    transport = ASGITransport(app=webhook_app)
    async with AsyncClient(transport=transport, base_url="http://webhook") as client:
        yield client


async def test_webhook_sink_sends_hmac(
    webhook_app: FastAPI, webhook_client: AsyncClient
) -> None:
    sink = WebhookSink(
        "http://webhook/hook",
        "topsecret",
        timeout=2.0,
        max_retries=0,
        backoff_seconds=0.0,
        client=webhook_client,
    )
    await sink.write("e1", {"ok": True})
    assert webhook_app.state.received[0]["event_id"] == "e1"


async def test_webhook_sink_retries_then_succeeds(
    webhook_app: FastAPI, webhook_client: AsyncClient
) -> None:
    webhook_app.state.fail_times = 2
    sink = WebhookSink(
        "http://webhook/hook",
        "topsecret",
        timeout=2.0,
        max_retries=3,
        backoff_seconds=0.0,
        client=webhook_client,
    )
    await sink.write("e1", {"ok": True})
    assert len(webhook_app.state.received) == 1


async def test_webhook_sink_exhausts_retries(
    webhook_app: FastAPI, webhook_client: AsyncClient
) -> None:
    webhook_app.state.fail_times = 10
    sink = WebhookSink(
        "http://webhook/hook",
        "topsecret",
        timeout=2.0,
        max_retries=1,
        backoff_seconds=0.0,
        client=webhook_client,
    )
    with pytest.raises(SinkError):
        await sink.write("e1", {"ok": True})


async def test_webhook_pipeline_hmac_and_retry(
    client: AsyncClient,
    webhook_app: FastAPI,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    webhook_app.state.fail_times = 1
    original_write = WebhookSink.write

    async def _fake_write(self: WebhookSink, event_id: str, payload: dict[str, Any]) -> None:
        transport = ASGITransport(app=webhook_app)
        async with AsyncClient(transport=transport, base_url="http://webhook") as hook_client:
            proxied = WebhookSink(
                "http://webhook/hook",
                self._secret,
                timeout=self._timeout,
                max_retries=self._max_retries,
                backoff_seconds=self._backoff,
                client=hook_client,
            )
            await original_write(proxied, event_id, payload)

    monkeypatch.setattr(WebhookSink, "write", _fake_write)

    await register_schema(client)
    pipeline = await create_pipeline(
        client,
        sinks=[
            {
                "type": "webhook",
                "url": "http://webhook/hook",
                "secret": "topsecret",
                "max_retries": 3,
                "retry_backoff_seconds": 0.0,
            }
        ],
    )
    await client.post(
        "/api/topics/users/events",
        json={"event_id": "hook-1", "payload": ACTIVE_USER},
    )
    run = await client.post(f"/api/pipelines/{pipeline['id']}/run")
    assert run.status_code == 200
    assert run.json()["transformed"] == 1
    assert webhook_app.state.received[0]["event_id"] == "hook-1"


async def test_webhook_failure_routes_to_dlq(
    client: AsyncClient,
    webhook_app: FastAPI,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    webhook_app.state.fail_times = 50
    original_write = WebhookSink.write

    async def _fake_write(self: WebhookSink, event_id: str, payload: dict[str, Any]) -> None:
        transport = ASGITransport(app=webhook_app)
        async with AsyncClient(transport=transport, base_url="http://webhook") as hook_client:
            proxied = WebhookSink(
                "http://webhook/hook",
                self._secret,
                timeout=self._timeout,
                max_retries=self._max_retries,
                backoff_seconds=self._backoff,
                client=hook_client,
            )
            await original_write(proxied, event_id, payload)

    monkeypatch.setattr(WebhookSink, "write", _fake_write)

    await register_schema(client)
    pipeline = await create_pipeline(
        client,
        sinks=[
            {
                "type": "webhook",
                "url": "http://webhook/hook",
                "secret": "topsecret",
                "max_retries": 1,
                "retry_backoff_seconds": 0.0,
            }
        ],
    )
    await client.post(
        "/api/topics/users/events",
        json={"event_id": "hook-fail", "payload": ACTIVE_USER},
    )
    run = await client.post(f"/api/pipelines/{pipeline['id']}/run")
    assert run.json()["dlq"] == 1
    records = (await client.get(f"/api/pipelines/{pipeline['id']}/dlq")).json()
    assert records[0]["error_type"] == "sink"


async def test_invalid_sqlite_table_name() -> None:
    from streamsync.sinks import SqliteTableSink

    class Dummy:
        pass

    with pytest.raises(SinkError):
        SqliteTableSink(Dummy(), "bad-name;drop")  # type: ignore[arg-type]


async def test_jsonl_sink_requires_path(app_settings: Settings) -> None:
    from streamsync.sinks import build_sinks

    class DummySession:
        pass

    with pytest.raises(SinkError):
        build_sinks(
            [{"type": "jsonl_file"}],
            session=DummySession(),  # type: ignore[arg-type]
            settings=app_settings,
        )
