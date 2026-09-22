import asyncio
import socket

import psycopg
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from app.config import Settings
from app.db import check_database


def test_live_reports_alive(client: TestClient) -> None:
    response = client.get("/api/v1/health/live")

    assert response.status_code == 200
    assert response.json() == {"status": "alive"}


def test_ready_reports_ready_when_database_check_passes(client: TestClient) -> None:
    response = client.get("/api/v1/health/ready")

    assert response.status_code == 200
    assert response.json() == {"status": "ready", "checks": {"database": "ok"}}


def test_ready_reports_503_when_database_check_fails(unready_client: TestClient) -> None:
    response = unready_client.get("/api/v1/health/ready")

    assert response.status_code == 503
    body = response.json()
    assert body == {"status": "not_ready", "checks": {"database": "error"}}
    # The underlying error must not leak to clients.
    assert "connection refused" not in response.text


def _unused_local_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
    return port


def test_check_database_raises_when_postgres_is_unreachable() -> None:
    settings = Settings(
        database_host="127.0.0.1",
        database_port=_unused_local_port(),
        database_password=SecretStr("not-a-real-password"),
        database_timeout_seconds=1,
    )

    with pytest.raises(psycopg.OperationalError):
        asyncio.run(check_database(settings))
