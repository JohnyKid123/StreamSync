# StreamSync

Schema-validated event-streaming ETL and DLQ pipeline engine in Python 3.12 / FastAPI.

StreamSync ingests events onto durable topics, validates them against a versioned JSON Schema registry, applies ordered transform stages, writes to pluggable sinks, and dead-letters anything that fails validation, transformation, or delivery. Duplicate deliveries are skipped with an idempotency window, and consumer offsets are checkpointed after every batch.

## Architecture

```mermaid
flowchart LR
    Producer["Producers"] -->|POST /api/topics/:topic/events| Ingest["Ingest API"]
    Ingest --> TopicLog["Topic event log"]
    Registry["Versioned JSON Schema Registry"] --> Pipeline["Pipeline runner"]
    TopicLog --> Pipeline
    Pipeline --> Dedup["Idempotency window"]
    Dedup --> Transforms["Transform stages"]
    Transforms --> Sinks["Sinks: sqlite_table / jsonl_file / webhook"]
    Pipeline -->|validation / transform / sink errors| DLQ["Dead-letter queue"]
    DLQ -->|POST .../dlq/replay| Pipeline
    Pipeline --> Checkpoints["Checkpointed offsets"]
    Pipeline --> Metrics["GET /metrics"]
```

### Schema registry

`POST /api/schemas/{name}/versions` stores an immutable JSON Schema. Compatibility modes:

| Mode | Meaning |
| --- | --- |
| `BACKWARD` | New schema can read data written with the previous schema |
| `FORWARD` | Previous schema can read data written with the new schema |
| `NONE` | Skip compatibility checks |

Pipelines bind to a schema name and optional pinned version. Unpinned pipelines always validate against the latest version.

### ETL pipelines

`POST /api/pipelines` accepts:

- `source_topic` and `schema_name`
- ordered `transforms`: `rename_fields`, `drop_fields`, `filter_expr`, `mask_pii`, `enrich_static`, `type_cast`
- `sinks`: `sqlite_table`, `jsonl_file`, `webhook` (HMAC-SHA256 + retries)
- `batch_size`, `max_concurrency`, `idempotency_key_path`

`POST /api/pipelines/{id}/run` drains the topic from the last checkpoint (or a single batch with `{"drain": false}`).

### DLQ and replay

Failed events land in the pipeline DLQ with `error_type`, `error_message`, and diagnostics.

- `GET /api/pipelines/{id}/dlq`
- `POST /api/pipelines/{id}/dlq/replay` with `{"dlq_ids": [1]}` or `{"all": true}`

After a schema or pipeline fix, replay reprocesses the original payload through the current definition.

## Quickstart

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
uvicorn streamsync.main:app --reload --port 8000
```

SQLite is the default (`sqlite+aiosqlite:///./streamsync.db`). OpenAPI lives at [http://localhost:8000/docs](http://localhost:8000/docs).

### Docker Compose (PostgreSQL)

```bash
docker compose up --build
```

The API listens on port 8000 and talks to PostgreSQL through `asyncpg`.

## Curl walkthrough

Register a schema:

```bash
curl -s -X POST http://localhost:8000/api/schemas/user.events/versions \
  -H 'content-type: application/json' \
  -d '{
    "compatibility": "BACKWARD",
    "schema": {
      "type": "object",
      "additionalProperties": false,
      "required": ["user_id", "email", "status"],
      "properties": {
        "user_id": {"type": "string"},
        "email": {"type": "string"},
        "status": {"type": "string"},
        "ssn": {"type": "string"}
      }
    }
  }'
```

Create a pipeline:

```bash
curl -s -X POST http://localhost:8000/api/pipelines \
  -H 'content-type: application/json' \
  -d '{
    "name": "users-etl",
    "source_topic": "users",
    "schema_name": "user.events",
    "transforms": [
      {"type": "mask_pii", "fields": ["email", "ssn"], "strategy": "redact"},
      {"type": "enrich_static", "fields": {"source": "streamsync"}}
    ],
    "sinks": [{"type": "sqlite_table", "table": "users_sink"}],
    "batch_size": 100,
    "max_concurrency": 4
  }'
```

Ingest events (single or batch):

```bash
curl -s -X POST http://localhost:8000/api/topics/users/events \
  -H 'content-type: application/json' \
  -d '{"event_id":"e1","payload":{"user_id":"u1","email":"alex@example.com","status":"active","ssn":"123-45-6789"}}'
```

Run the pipeline, inspect checkpoints and the DLQ:

```bash
PIPE=... # id from the create response
curl -s -X POST http://localhost:8000/api/pipelines/$PIPE/run
curl -s http://localhost:8000/api/pipelines/$PIPE/checkpoints
curl -s http://localhost:8000/api/pipelines/$PIPE/dlq
curl -s -X POST http://localhost:8000/api/pipelines/$PIPE/dlq/replay \
  -H 'content-type: application/json' \
  -d '{"all": true}'
curl -s http://localhost:8000/metrics
```

Evolve the schema with an optional field (BACKWARD compatible):

```bash
curl -s -X POST http://localhost:8000/api/schemas/user.events/versions \
  -H 'content-type: application/json' \
  -d '{
    "compatibility": "BACKWARD",
    "schema": {
      "type": "object",
      "additionalProperties": false,
      "required": ["user_id", "email", "status"],
      "properties": {
        "user_id": {"type": "string"},
        "email": {"type": "string"},
        "status": {"type": "string"},
        "ssn": {"type": "string"},
        "country": {"type": "string"}
      }
    }
  }'
```

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `STREAMSYNC_DATABASE_URL` | `sqlite+aiosqlite:///./streamsync.db` | Async SQLAlchemy URL (`postgresql+asyncpg://...` in Compose) |
| `STREAMSYNC_DATA_DIR` | `./data` | JSONL sink root and runtime files |
| `STREAMSYNC_WEBHOOK_MAX_RETRIES` | `3` | Default webhook retry budget |
| `STREAMSYNC_WEBHOOK_TIMEOUT_SECONDS` | `5` | Webhook HTTP timeout |

## API

| Method | Path | Description |
| --- | --- | --- |
| `POST` | `/api/schemas/{name}/versions` | Register a schema version |
| `GET` | `/api/schemas/{name}` | Fetch a schema family |
| `POST` | `/api/pipelines` | Create a pipeline |
| `PATCH` | `/api/pipelines/{id}` | Fix schema binding or transforms before replay |
| `POST` | `/api/topics/{topic}/events` | Ingest a single event or a batch |
| `POST` | `/api/pipelines/{id}/run` | Trigger / drain a batch |
| `GET` | `/api/pipelines/{id}/checkpoints` | Read the durable offset |
| `GET` | `/api/pipelines/{id}/dlq` | Inspect dead letters |
| `POST` | `/api/pipelines/{id}/dlq/replay` | Replay one, many, or all DLQ records |
| `GET` | `/health` | Liveness |
| `GET` | `/metrics` | Prometheus text metrics |
| `GET` | `/docs` | Swagger UI |

## Development

```bash
ruff check .
mypy src
pytest -v
```

CI runs the same three commands on Python 3.12.
