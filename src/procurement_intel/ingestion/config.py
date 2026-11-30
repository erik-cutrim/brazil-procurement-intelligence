"""Typed ingestion settings, read from environment variables (no .env file is loaded)."""

from pathlib import Path
from urllib.parse import urlsplit

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from procurement_intel import __version__

DEFAULT_USER_AGENT = (
    f"brazil-procurement-intelligence/{__version__} "
    "(+https://github.com/erik-cutrim/brazil-procurement-intelligence)"
)


class IngestionSettings(BaseSettings):
    """Defaults are deliberately conservative. None of them is an official limit: neither PNCP
    nor Compras.gov.br documents a rate limit (verified 2026-09-22, see DATA_SOURCES.md)."""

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

    # Compras.gov.br open-data API (production only; the -hml environment is never used).
    comprasgov_base_url: str = "https://dadosabertos.compras.gov.br"
    # Official bounds 10..500 (Manual API v2.0; tamanhoPagina=501 -> HTTP 400 live).
    comprasgov_page_size: int = Field(default=500, ge=10, le=500)
    comprasgov_catalog_page_size: int = Field(default=500, ge=10, le=500)
    comprasgov_window_days: int = Field(default=1, ge=1, le=31)
    # The legacy listing accepts windows of up to 365 days (Manual API v2.0, §9.1).
    comprasgov_legacy_window_days: int = Field(default=7, ge=1, le=365)
    comprasgov_overlap_days: int = Field(default=2, ge=0, le=31)
    # Observed on 2026-09-22: the newest publication day served was 2026-09-14, so the
    # incremental default end stays this many days behind today (not an official SLA). A
    # query horizon only: the watermark moves no further than the newest day with records.
    comprasgov_publication_lag_days: int = Field(default=8, ge=1, le=60)

    # Receita Federal's public share of the CNPJ open data (WebDAV; verified 2026-11-30).
    cnpj_share_url: str = (
        "https://arquivos.receitafederal.gov.br/public.php/dav/files/"
        "gn672Ad4CF8N6TK/Dados/Cadastros/CNPJ"
    )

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

    @field_validator("cnpj_share_url")
    @classmethod
    def _official_share(cls, value: str) -> str:
        parts = urlsplit(value)
        if parts.scheme != "https" or parts.hostname != "arquivos.receitafederal.gov.br":
            raise ValueError("CNPJ releases are read only from Receita Federal's share over HTTPS")
        return value.rstrip("/")

    @field_validator("comprasgov_base_url")
    @classmethod
    def _production_only(cls, value: str) -> str:
        host = urlsplit(value).hostname or ""
        if urlsplit(value).scheme != "https" or host != "dadosabertos.compras.gov.br":
            raise ValueError("Compras.gov.br runs use the production API over HTTPS only")
        return value.rstrip("/")
