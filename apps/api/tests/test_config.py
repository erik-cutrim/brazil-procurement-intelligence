import pytest
from pydantic import ValidationError

from app.config import Settings


def test_database_password_is_required(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DATABASE_PASSWORD", raising=False)

    with pytest.raises(ValidationError, match="database_password"):
        Settings()


def test_settings_are_read_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("DATABASE_HOST", "postgres")
    monkeypatch.setenv("DATABASE_PASSWORD", "from-env")

    settings = Settings()

    assert settings.app_env == "production"
    assert settings.database_host == "postgres"
    assert settings.database_password.get_secret_value() == "from-env"
    assert "from-env" not in repr(settings)
