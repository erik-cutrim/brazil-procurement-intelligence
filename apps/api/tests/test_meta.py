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
    assert paths == {
        "/api/v1/health/live",
        "/api/v1/health/ready",
        "/api/v1/meta/version",
        "/api/v1/meta/data-status",
        "/api/v1/search",
        "/api/v1/facets",
        "/api/v1/procurements",
        "/api/v1/procurements/{procurement_id}",
        "/api/v1/suppliers/{supplier_id}",
        "/api/v1/buyers/{buyer_id}",
        "/api/v1/signals",
        "/api/v1/prices/groups/{price_group_id}",
        "/api/v1/stats/overview",
    }
    # Read-only API: no write, ingestion or admin operation is exposed.
    methods = {m for ops in response.json()["paths"].values() for m in ops}
    assert methods == {"get"}
