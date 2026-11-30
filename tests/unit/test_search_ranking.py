"""Rank fusion, metrics and catalogue-labelled queries (no database, no model)."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from procurement_intel.search.evaluate import Scores, catalogue_queries
from procurement_intel.search.query import fuse, vector_literal


def test_rrf_rewards_agreement_and_breaks_ties_by_id() -> None:
    lexical = [("a", 1, 9.0), ("b", 2, 5.0), ("c", 3, 1.0)]
    semantic = [("c", 1, 0.9), ("a", 2, 0.8), ("d", 3, 0.7)]
    hits = fuse(lexical, semantic, k=60)
    assert [h.document_id for h in hits] == ["a", "c", "b", "d"]
    assert hits[0].lexical_rank == 1
    assert hits[0].semantic_rank == 2
    assert hits[0].score == pytest.approx(1 / 61 + 1 / 62)
    tied = fuse([("y", 1, 1.0)], [("x", 1, 1.0)], k=60)
    assert [h.document_id for h in tied] == ["x", "y"]


def test_metrics_on_a_known_ranking() -> None:
    scores = Scores()
    scores.add(["x", "r1", "y", "r2"], frozenset({"r1", "r2"}))
    scores.add([], frozenset({"r3"}))
    summary = scores.summary()
    assert summary["recall@10"] == pytest.approx((1.0 + 0.0) / 2)
    assert summary["mrr@10"] == pytest.approx((0.5 + 0.0) / 2)
    assert summary["queries_without_results"] == 1


def test_vector_literal_is_pgvector_text() -> None:
    assert vector_literal([0.5, -1.0, 2.25]) == "[0.5,-1,2.25]"


def test_catalogue_queries_use_pdm_for_materials_and_names_for_services(tmp_path: Path) -> None:
    items = tmp_path / "items.parquet"
    pq.write_table(
        pa.table(
            {
                "procurement_id": ["p1", "p2", "p3", "p1", "p4", "p5"],
                "item_type": ["material", "material", "material", "service", "service", None],
                "catalog_pdm_name": ["Papel A4", "Papel A4", "Caneta", None, None, None],
                "catalog_description": ["x", "y", "z", "Limpeza predial", "Limpeza predial", "w"],
            }
        ),
        items,
    )
    queries = {q.text: q.relevant for q in catalogue_queries(items, min_relevant=2)}
    assert queries == {
        "Papel A4": frozenset({"p1", "p2"}),
        "Limpeza predial": frozenset({"p1", "p4"}),
    }
