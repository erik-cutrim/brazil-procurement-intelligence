"""Database settings for batch publication (the same variables as the API)."""

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class ServingSettings(BaseSettings):
    model_config = SettingsConfigDict(frozen=True, extra="ignore")

    database_host: str = "localhost"
    database_port: int = Field(default=5432, ge=1, le=65535)
    database_name: str = "procurement_intel"
    database_user: str = "procurement_intel"
    database_password: SecretStr
    database_connect_timeout_seconds: int = Field(default=10, ge=1, le=120)

    def conninfo(self) -> dict[str, object]:
        return {
            "host": self.database_host,
            "port": self.database_port,
            "dbname": self.database_name,
            "user": self.database_user,
            "password": self.database_password.get_secret_value(),
            "connect_timeout": self.database_connect_timeout_seconds,
            "application_name": "procintel-publish",
        }

    def sqlalchemy_url(self) -> str:
        from sqlalchemy.engine import URL

        return URL.create(
            "postgresql+psycopg",
            username=self.database_user,
            password=self.database_password.get_secret_value(),
            host=self.database_host,
            port=self.database_port,
            database=self.database_name,
        ).render_as_string(hide_password=False)
