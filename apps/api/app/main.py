"""Application factory.

Run with: uvicorn --factory app.main:create_app
"""

import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import APIRouter, FastAPI

from app import APP_NAME, __version__
from app.config import Settings
from app.db import DatabaseCheck, check_database
from app.routes import health, meta
from procurement_intel.logging_config import configure_logging

logger = logging.getLogger(__name__)

API_PREFIX = "/api/v1"


def create_app(
    settings: Settings | None = None,
    database_check: DatabaseCheck | None = None,
) -> FastAPI:
    """Build the FastAPI app. Arguments exist so tests can inject fakes."""
    resolved_settings = settings if settings is not None else Settings()
    configure_logging(resolved_settings.log_level)
    # Uvicorn installs its own handlers; send its records through the JSON root handler.
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        uvicorn_logger = logging.getLogger(name)
        uvicorn_logger.handlers.clear()
        uvicorn_logger.propagate = True

    async def default_database_check() -> None:
        await check_database(resolved_settings)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[None]:
        logger.info(
            "api started",
            extra={"version": __version__, "environment": resolved_settings.app_env},
        )
        yield
        logger.info("api stopped")

    app = FastAPI(
        title="Brazil Procurement Intelligence API",
        version=__version__,
        openapi_url=f"{API_PREFIX}/openapi.json",
        docs_url=f"{API_PREFIX}/docs",
        redoc_url=None,
        lifespan=lifespan,
    )
    app.state.settings = resolved_settings
    app.state.database_check = database_check or default_database_check

    api_v1 = APIRouter(prefix=API_PREFIX)
    api_v1.include_router(health.router)
    api_v1.include_router(meta.router)
    app.include_router(api_v1)

    logger.debug("app created", extra={"app_name": APP_NAME})
    return app
