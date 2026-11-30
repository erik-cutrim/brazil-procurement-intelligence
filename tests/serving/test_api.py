"""The HTTP API over a published sample: search, details, signals, overview."""

from collections.abc import Iterator
from pathlib import Path

import numpy as np
import pytest
from fastapi.testclient import TestClient
from search_testkit import FAKE_MODEL, HashedBagOfWords
from serving_testkit import PASSWORD

from app.config import Settings
from app.main import create_app
from procurement_intel.search.embedder import Matrix
from procurement_intel.search.index import build_embeddings
from procurement_intel.serving.config import ServingSettings
from procurement_intel.serving.publish import publish

pytestmark = pytest.mark.skipif(PASSWORD is None, reason="no test PostgreSQL configured")


class FakeQueryEncoder:
    def __init__(self) -> None:
        self.encoder = HashedBagOfWords()

    def encode(self, model_key: str, text: str) -> Matrix | None:
        assert model_key == FAKE_MODEL.key
        return np.asarray(self.encoder.embed_query(text))


@pytest.fixture(scope="module")
def api(gold_root: Path, serving_settings: ServingSettings) -> Iterator[TestClient]:
    manifest = build_embeddings(gold_root, "sample", HashedBagOfWords())
    publish(
        gold_root,
        "sample",
        serving_settings,
        embeddings=gold_root / manifest.path,
        embedding_model=FAKE_MODEL.key,
        embedding_dim=FAKE_MODEL.dim,
    )
    settings = Settings(
        app_env="test",
        database_host=serving_settings.database_host,
        database_port=serving_settings.database_port,
        database_name=serving_settings.database_name,
        database_user=serving_settings.database_user,
        database_password=serving_settings.database_password,
    )
    app = create_app(settings=settings)
    app.state.query_encoder = FakeQueryEncoder()
    with TestClient(app) as client:
        yield client


def test_data_status_describes_the_publication(api: TestClient) -> None:
    body = api.get("/api/v1/meta/data-status").json()
    assert body["gold_run_id"] == "sample"
    assert body["embedding_model"] == FAKE_MODEL.key
    assert body["semantic_search"] is True
    assert body["coverage"]["procurements"] == body["row_counts"]["procurement"]
    assert {s["url"] for s in body["sources"]} >= {"https://pncp.gov.br"}


def test_hybrid_search_finds_and_explains_ranks(api: TestClient) -> None:
    body = api.get("/api/v1/search", params={"q": "manutenção sintética"}).json()
    assert body["mode_used"] == "hybrid"
    top = body["results"][0]
    assert top["procurement"]["object_description"].startswith("Contratação sintética de manut")
    assert top["lexical_rank"] == 1
    assert top["semantic_rank"] == 1


def test_lexical_search_and_filters(api: TestClient) -> None:
    body = api.get(
        "/api/v1/search", params={"q": "aquisição", "mode": "lexical", "uf": "ZZ"}
    ).json()
    assert body["mode_used"] == "lexical"
    assert body["results"] == []
    assert api.get("/api/v1/search", params={"q": "x"}).status_code == 422  # too short


def test_procurement_detail_carries_items_awards_signals_and_sources(api: TestClient) -> None:
    listing = api.get("/api/v1/procurements", params={"limit": 50}).json()["results"]
    flagged = next(p for p in listing if p["signals_count"])
    body = api.get(f"/api/v1/procurements/{flagged['procurement_id']}").json()
    assert body["procurement"]["procurement_id"] == flagged["procurement_id"]
    assert body["items"]
    assert body["signals"][0]["explanation"]
    systems = {p["source_system"] for p in body["provenance"]}
    assert "pncp" in systems
    assert all(p["raw_sha256"] for p in body["provenance"])


def test_supplier_and_buyer_pages(api: TestClient) -> None:
    signal = api.get("/api/v1/signals").json()[0]
    supplier = api.get(f"/api/v1/suppliers/{signal['supplier_id']}").json()
    assert supplier["supplier"]["registration_status"] == "INAPTA"
    assert supplier["signals"]
    buyer = api.get(f"/api/v1/buyers/{signal['buyer_id']}").json()
    assert buyer["totals"]["procurements"] >= 1
    assert buyer["top_suppliers"]


def test_overview_and_not_found(api: TestClient) -> None:
    overview = api.get("/api/v1/stats/overview").json()
    assert overview["totals"]["procurements"] >= 1
    assert overview["monthly"]
    missing = "0" * 64
    assert api.get(f"/api/v1/procurements/{missing}").status_code == 404
    assert api.get("/api/v1/procurements/not-a-hash").status_code == 422
