"""Typed runtime configuration, read from environment variables."""

from pathlib import Path
from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """API settings. Field names map to upper-case environment variables."""

    model_config = SettingsConfigDict(frozen=True, extra="ignore")

    app_env: str = "development"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"

    database_host: str = "localhost"
    database_port: int = Field(default=5432, ge=1, le=65535)
    database_name: str = "procurement_intel"
    database_user: str = "procurement_intel"
    # Required on purpose: there is no default credential.
    database_password: SecretStr
    database_timeout_seconds: int = Field(default=3, ge=1, le=60)
    # Every API statement is read-only and bounded in time.
    database_statement_timeout_ms: int = Field(default=5000, ge=100, le=60000)
    database_pool_min_size: int = Field(default=1, ge=0, le=20)
    database_pool_max_size: int = Field(default=8, ge=1, le=50)
    # Where the ONNX embedding models are cached (a volume in containers).
    embedding_models_dir: Path = Path("/models")
