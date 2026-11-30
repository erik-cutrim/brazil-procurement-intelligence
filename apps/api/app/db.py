"""PostgreSQL access used by the API."""

import asyncio
from collections.abc import Awaitable, Callable

import psycopg
from fastapi import Request
from psycopg_pool import ConnectionPool

from app.config import Settings

type DatabaseCheck = Callable[[], Awaitable[None]]


async def check_database(settings: Settings) -> None:
    """Connect to PostgreSQL and run a trivial query; raise if it is unreachable."""
    async with asyncio.timeout(settings.database_timeout_seconds + 1):
        async with await psycopg.AsyncConnection.connect(
            host=settings.database_host,
            port=settings.database_port,
            dbname=settings.database_name,
            user=settings.database_user,
            password=settings.database_password.get_secret_value(),
            connect_timeout=settings.database_timeout_seconds,
            application_name="procurement-intel-api",
        ) as conn:
            await conn.execute("SELECT 1")


def get_database_check(request: Request) -> DatabaseCheck:
    """FastAPI dependency returning the database check configured on the app."""
    check: DatabaseCheck = request.app.state.database_check
    return check


def create_pool(settings: Settings) -> ConnectionPool:
    """Read-only connections with a statement timeout; opened lazily (the API starts even
    when PostgreSQL is not reachable yet, and readiness reports it)."""
    options = (
        "-c default_transaction_read_only=on "
        f"-c statement_timeout={settings.database_statement_timeout_ms}"
    )
    return ConnectionPool(
        kwargs={
            "host": settings.database_host,
            "port": settings.database_port,
            "dbname": settings.database_name,
            "user": settings.database_user,
            "password": settings.database_password.get_secret_value(),
            "connect_timeout": settings.database_timeout_seconds,
            "application_name": "procurement-intel-api",
            "options": options,
        },
        min_size=settings.database_pool_min_size,
        max_size=settings.database_pool_max_size,
        timeout=settings.database_timeout_seconds + 2,
        open=False,
    )
