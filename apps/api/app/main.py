"""Application factory.

Run with: uvicorn --factory app.main:create_app
"""

import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import APIRouter, FastAPI

from app import APP_NAME, __version__
from app.config import Settings
from app.db import DatabaseCheck, check_database, create_pool
from app.query_encoder import QueryEncoder
from app.repository import Repository
from app.routes import data, health, meta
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

    pool = create_pool(resolved_settings)

    async def default_database_check() -> None:
        await check_database(resolved_settings)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[None]:
        pool.open(wait=False)
        logger.info(
            "api started",
            extra={"version": __version__, "environment": resolved_settings.app_env},
        )
        yield
        pool.close()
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
    app.state.repository = Repository(pool)
    app.state.query_encoder = QueryEncoder(resolved_settings.embedding_models_dir)

    api_v1 = APIRouter(prefix=API_PREFIX)
    api_v1.include_router(health.router)
    api_v1.include_router(meta.router)
    api_v1.include_router(data.router)
    app.include_router(api_v1)

    logger.debug("app created", extra={"app_name": APP_NAME})
    return app
