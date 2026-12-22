"""Schema registry and compatibility tests."""

from __future__ import annotations

from httpx import AsyncClient

from tests.conftest import USER_SCHEMA_V1, USER_SCHEMA_V2_BACKWARD, register_schema


async def test_register_first_schema_version(client: AsyncClient) -> None:
    body = await register_schema(client)
    assert body["name"] == "user.events"
    assert body["version"] == 1
    assert body["compatibility"] == "BACKWARD"


async def test_register_second_backward_compatible_version(client: AsyncClient) -> None:
    await register_schema(client)
    response = await client.post(
        "/api/schemas/user.events/versions",
        json={"schema": USER_SCHEMA_V2_BACKWARD, "compatibility": "BACKWARD"},
    )
    assert response.status_code == 200
    assert response.json()["version"] == 2


async def test_get_schema_returns_versions(client: AsyncClient) -> None:
    await register_schema(client)
    response = await client.get("/api/schemas/user.events")
    assert response.status_code == 200
    payload = response.json()
    assert payload["name"] == "user.events"
    assert len(payload["versions"]) == 1


async def test_list_schemas(client: AsyncClient) -> None:
    await register_schema(client, name="alpha")
    await register_schema(client, name="beta")
    response = await client.get("/api/schemas")
    assert response.status_code == 200
    names = {item["name"] for item in response.json()}
    assert names == {"alpha", "beta"}


async def test_backward_incompatible_new_required_field(client: AsyncClient) -> None:
    await register_schema(client)
    broken = {
        **USER_SCHEMA_V1,
        "required": ["user_id", "email", "status", "country"],
        "properties": {
            **USER_SCHEMA_V1["properties"],
            "country": {"type": "string"},
        },
    }
    response = await client.post(
        "/api/schemas/user.events/versions",
        json={"schema": broken, "compatibility": "BACKWARD"},
    )
    assert response.status_code == 409
    assert "reasons" in response.json()["detail"]


async def test_backward_incompatible_type_change(client: AsyncClient) -> None:
    await register_schema(client)
    broken = {
        **USER_SCHEMA_V1,
        "properties": {
            **USER_SCHEMA_V1["properties"],
            "user_id": {"type": "integer"},
        },
    }
    response = await client.post(
        "/api/schemas/user.events/versions",
        json={"schema": broken, "compatibility": "BACKWARD"},
    )
    assert response.status_code == 409


async def test_forward_compatible_add_required_field(client: AsyncClient) -> None:
    open_schema = {**USER_SCHEMA_V1, "additionalProperties": True}
    await register_schema(client, schema=open_schema)
    evolved = {
        **open_schema,
        "required": ["user_id", "email", "status", "country"],
        "properties": {
            **USER_SCHEMA_V1["properties"],
            "country": {"type": "string"},
        },
    }
    response = await client.post(
        "/api/schemas/user.events/versions",
        json={"schema": evolved, "compatibility": "FORWARD"},
    )
    assert response.status_code == 200
    assert response.json()["version"] == 2


async def test_forward_incompatible_remove_required_field(client: AsyncClient) -> None:
    await register_schema(client)
    evolved = {
        **USER_SCHEMA_V1,
        "required": ["user_id", "email"],
    }
    response = await client.post(
        "/api/schemas/user.events/versions",
        json={"schema": evolved, "compatibility": "FORWARD"},
    )
    assert response.status_code == 409


async def test_none_compatibility_skips_checks(client: AsyncClient) -> None:
    await register_schema(client)
    broken = {
        "type": "object",
        "required": ["totally_new"],
        "properties": {"totally_new": {"type": "boolean"}},
    }
    response = await client.post(
        "/api/schemas/user.events/versions",
        json={"schema": broken, "compatibility": "NONE"},
    )
    assert response.status_code == 200
    assert response.json()["compatibility"] == "NONE"


async def test_unknown_schema_returns_404(client: AsyncClient) -> None:
    response = await client.get("/api/schemas/missing")
    assert response.status_code == 404


async def test_invalid_json_schema_rejected(client: AsyncClient) -> None:
    response = await client.post(
        "/api/schemas/bad/versions",
        json={"schema": {"type": "not-a-real-type"}, "compatibility": "NONE"},
    )
    assert response.status_code == 400


async def test_backward_enum_value_removed_is_incompatible(client: AsyncClient) -> None:
    await register_schema(client)
    broken = {
        **USER_SCHEMA_V1,
        "properties": {
            **USER_SCHEMA_V1["properties"],
            "status": {"type": "string", "enum": ["active"]},
        },
    }
    response = await client.post(
        "/api/schemas/user.events/versions",
        json={"schema": broken, "compatibility": "BACKWARD"},
    )
    assert response.status_code == 409
