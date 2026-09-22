"""PostgreSQL access used by the API."""

import asyncio
from collections.abc import Awaitable, Callable

import psycopg
from fastapi import Request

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
