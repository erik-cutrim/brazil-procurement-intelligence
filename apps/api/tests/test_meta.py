from importlib.metadata import version

from fastapi.testclient import TestClient


def test_version_reports_name_version_and_environment(client: TestClient) -> None:
    response = client.get("/api/v1/meta/version")

    assert response.status_code == 200
    assert response.json() == {
        "name": "brazil-procurement-intelligence-api",
        "version": version("procurement-intel-api"),
        "environment": "test",
    }


def test_openapi_schema_is_served_under_api_prefix(client: TestClient) -> None:
    response = client.get("/api/v1/openapi.json")

    assert response.status_code == 200
    paths = set(response.json()["paths"])
    assert paths == {"/api/v1/health/live", "/api/v1/health/ready", "/api/v1/meta/version"}
