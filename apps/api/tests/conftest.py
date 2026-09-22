from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from app.config import Settings
from app.db import DatabaseCheck
from app.main import create_app


@pytest.fixture
def settings() -> Settings:
    return Settings(app_env="test", database_password=SecretStr("not-a-real-password"))


async def passing_check() -> None:
    return None


async def failing_check() -> None:
    raise OSError("connection refused")


def build_client(settings: Settings, database_check: DatabaseCheck) -> TestClient:
    return TestClient(create_app(settings=settings, database_check=database_check))


@pytest.fixture
def client(settings: Settings) -> Iterator[TestClient]:
    with build_client(settings, passing_check) as test_client:
        yield test_client


@pytest.fixture
def unready_client(settings: Settings) -> Iterator[TestClient]:
    with build_client(settings, failing_check) as test_client:
        yield test_client
