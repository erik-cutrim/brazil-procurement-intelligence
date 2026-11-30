"""Embeddings published with a Gold run, and lexical / semantic / hybrid search on them."""

import shutil
from pathlib import Path

import psycopg
import pytest
from search_testkit import FAKE_MODEL, HashedBagOfWords
from serving_testkit import PASSWORD

from procurement_intel.search.index import build_embeddings, model_dir
from procurement_intel.search.query import Filters, search
from procurement_intel.serving.config import ServingSettings
from procurement_intel.serving.publish import publish

pytestmark = pytest.mark.skipif(PASSWORD is None, reason="no test PostgreSQL configured")


def test_embeddings_are_cached_by_text(gold_root: Path) -> None:
    shutil.rmtree(model_dir(gold_root, FAKE_MODEL), ignore_errors=True)  # other tests' cache
    encoder = HashedBagOfWords()
    first = build_embeddings(gold_root, "sample", encoder)
    assert first.computed == first.documents == encoder.documents_embedded
    second = build_embeddings(gold_root, "sample", encoder)
    assert second.computed == 0
    assert second.cache_hits == first.documents
    assert encoder.documents_embedded == first.documents


@pytest.fixture
def published_with_embeddings(gold_root: Path, serving_settings: ServingSettings) -> str:
    manifest = build_embeddings(gold_root, "sample", HashedBagOfWords())
    publish(
        gold_root,
        "sample",
        serving_settings,
        embeddings=gold_root / manifest.path,
        embedding_model=FAKE_MODEL.key,
        embedding_dim=FAKE_MODEL.dim,
        vector_index="hnsw",
    )
    return "sample"


def test_search_modes_agree_on_an_exact_object(
    published_with_embeddings: str, serving_settings: ServingSettings
) -> None:
    encoder = HashedBagOfWords()
    text = "manutenção sintética"
    vector = encoder.embed_query(text)
    with psycopg.connect(**serving_settings.conninfo()) as conn:  # type: ignore[arg-type]
        (expected,) = conn.execute(
            "SELECT procurement_id FROM serving.procurement WHERE object_description LIKE %s",
            ("Contratação sintética de manutenção%",),
        ).fetchone() or (None,)
        (model,) = conn.execute(
            "SELECT embedding_model FROM ops.publication ORDER BY publication_id DESC LIMIT 1"
        ).fetchone() or (None,)
        assert model == FAKE_MODEL.key
        lexical = search(conn, text, mode="lexical")
        semantic = search(conn, text, mode="semantic", query_vector=vector)
        hybrid = search(conn, text, mode="hybrid", query_vector=vector)
        filtered = search(conn, text, mode="hybrid", query_vector=vector, filters=Filters(uf="ZZ"))
    assert lexical[0].document_id == expected
    assert semantic[0].document_id == expected
    assert hybrid[0].document_id == expected
    assert hybrid[0].lexical_rank == 1
    assert hybrid[0].semantic_rank == 1
    assert filtered == []


def test_semantic_search_needs_a_vector(
    published_with_embeddings: str, serving_settings: ServingSettings
) -> None:
    with (
        psycopg.connect(**serving_settings.conninfo()) as conn,  # type: ignore[arg-type]
        pytest.raises(ValueError, match="needs a query embedding"),
    ):
        search(conn, "x", mode="semantic")
