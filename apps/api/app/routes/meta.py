"""Service metadata."""

from typing import Annotated

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel

from app import APP_NAME, __version__
from app.config import Settings

router = APIRouter(prefix="/meta", tags=["meta"])


class VersionResponse(BaseModel):
    name: str
    version: str
    environment: str


def get_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


@router.get("/version")
async def version(settings: Annotated[Settings, Depends(get_settings)]) -> VersionResponse:
    """Application name, version and deployment environment."""
    return VersionResponse(name=APP_NAME, version=__version__, environment=settings.app_env)
