"""PostgreSQL fixtures for the serving tests.

The tests run only when ``PROCINTEL_TEST_DATABASE_PASSWORD`` is set (and the server at
``PROCINTEL_TEST_DATABASE_HOST``/``PORT`` is reachable, e.g. the dev override on
127.0.0.1:15432). Each test session creates a throwaway database and drops it at the end.
"""

import os
import uuid
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from psycopg import sql
from pydantic import SecretStr
from serving_testkit import PASSWORD

from procurement_intel.serving.config import ServingSettings

pytestmark = pytest.mark.skipif(PASSWORD is None, reason="no test PostgreSQL configured")


def _admin_settings() -> ServingSettings:
    return ServingSettings(
        database_host=os.environ.get("PROCINTEL_TEST_DATABASE_HOST", "127.0.0.1"),
        database_port=int(os.environ.get("PROCINTEL_TEST_DATABASE_PORT", "15432")),
        database_name=os.environ.get("PROCINTEL_TEST_DATABASE_NAME", "procurement_intel"),
        database_user=os.environ.get("PROCINTEL_TEST_DATABASE_USER", "procurement_intel"),
        database_password=SecretStr(PASSWORD or ""),
    )


@pytest.fixture(scope="session")
def serving_settings() -> Iterator[ServingSettings]:
    if PASSWORD is None:
        pytest.skip("no test PostgreSQL configured")
    admin = _admin_settings()
    name = f"procintel_test_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(autocommit=True, **admin.conninfo()) as conn:  # type: ignore[arg-type]
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        yield admin.model_copy(update={"database_name": name})
    finally:
        with psycopg.connect(autocommit=True, **admin.conninfo()) as conn:  # type: ignore[arg-type]
            conn.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )


@pytest.fixture(scope="session")
def gold_root(sample_root: Path) -> Path:
    """The sample data root, whose ``pipeline sample`` already built Gold run ``sample``."""
    return sample_root
