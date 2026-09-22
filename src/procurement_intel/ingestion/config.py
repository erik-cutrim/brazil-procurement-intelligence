"""Typed ingestion settings, read from environment variables (no .env file is loaded)."""

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from procurement_intel import __version__

DEFAULT_USER_AGENT = (
    f"brazil-procurement-intelligence/{__version__} "
    "(+https://github.com/erik-cutrim/brazil-procurement-intelligence)"
)


class IngestionSettings(BaseSettings):
    """Defaults are deliberately conservative. None of them is an official PNCP limit:
    PNCP does not document a rate limit (verified 2026-09-22, see DATA_SOURCES.md)."""

    model_config = SettingsConfigDict(frozen=True, extra="ignore")

    data_root: Path = Path("data")

    pncp_consulta_base_url: str = "https://pncp.gov.br/api/consulta"
    pncp_api_base_url: str = "https://pncp.gov.br/api/pncp"
    # Official bounds for /v1/contratacoes/publicacao and contracts: 10..50 (OpenAPI + live).
    pncp_page_size: int = Field(default=50, ge=10, le=50)
    # /itens has no documented maximum; 50 was accepted live.
    pncp_items_page_size: int = Field(default=50, ge=1, le=50)
    pncp_window_days: int = Field(default=1, ge=1, le=31)
    pncp_overlap_days: int = Field(default=2, ge=0, le=31)

    http_user_agent: str = DEFAULT_USER_AGENT
    http_connect_timeout_seconds: float = Field(default=10.0, gt=0)
    http_read_timeout_seconds: float = Field(default=60.0, gt=0)
    http_total_timeout_seconds: float = Field(default=120.0, gt=0)
    http_max_attempts: int = Field(default=5, ge=1, le=10)
    http_backoff_base_seconds: float = Field(default=1.0, ge=0)
    http_backoff_max_seconds: float = Field(default=60.0, ge=0)
    http_retry_after_max_seconds: float = Field(default=300.0, ge=0)
    http_max_concurrency: int = Field(default=2, ge=1, le=8)
    http_min_interval_seconds: float = Field(default=0.5, ge=0)
