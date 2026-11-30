"""Data endpoints before the first publication answer 503, not 500."""

from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.repository import NotPublishedError


class EmptyRepository:
    def publication(self) -> dict[str, object]:
        raise NotPublishedError


def test_data_endpoints_are_unavailable_until_something_is_published(settings: Settings) -> None:
    app = create_app(settings=settings)
    app.state.repository = EmptyRepository()
    with TestClient(app) as client:
        for path in ("/api/v1/meta/data-status", "/api/v1/stats/overview", "/api/v1/signals"):
            response = client.get(path)
            assert response.status_code == 503, path
            assert response.json() == {"detail": "no data has been published yet"}
