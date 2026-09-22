"""Typed runtime configuration, read from environment variables."""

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
