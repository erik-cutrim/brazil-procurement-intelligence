"""Liveness and readiness probes."""

import logging
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Response, status
from pydantic import BaseModel

from app.db import DatabaseCheck, get_database_check

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/health", tags=["health"])

type CheckResult = Literal["ok", "error"]


class LiveResponse(BaseModel):
    status: Literal["alive"] = "alive"


class ReadyResponse(BaseModel):
    status: Literal["ready", "not_ready"]
    checks: dict[str, CheckResult]


@router.get("/live")
async def live() -> LiveResponse:
    """The process is running and serving requests."""
    return LiveResponse()


@router.get(
    "/ready",
    responses={status.HTTP_503_SERVICE_UNAVAILABLE: {"model": ReadyResponse}},
)
async def ready(
    response: Response,
    check_database: Annotated[DatabaseCheck, Depends(get_database_check)],
) -> ReadyResponse:
    """The API can reach its dependencies (currently only PostgreSQL)."""
    try:
        await check_database()
    except Exception:
        # Any failure means "not ready"; details go to the log, not the response.
        logger.warning("readiness check failed: database", exc_info=True)
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return ReadyResponse(status="not_ready", checks={"database": "error"})
    return ReadyResponse(status="ready", checks={"database": "ok"})
