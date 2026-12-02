"""`procintel eval search`: retrieval quality on queries labelled by the official catalogue.

Labels come from the CATMAT/CATSER catalogue, not from the texts being searched: a query is
the name of a material standard (PDM) or of a service, and the relevant procurements are
those buying at least one item that the source coded under it. Buyers describe items in
their own words, so the query and the relevant documents share a concept, not necessarily
words. Queries with fewer than ``min_relevant`` or more than ``max_relevant`` relevant
procurements are left out (too sparse to rank, or too generic to discriminate).

Lexical retrieval runs in PostgreSQL on the published run (the production query); dense
retrieval is exact cosine search over the cached embeddings; hybrid fuses both with RRF,
exactly like ``query.search``. Metrics: Recall@10, MRR@10 and nDCG@10 (binary relevance).
"""

import gc
import hashlib
import math
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import psycopg
import pyarrow.parquet as pq

from procurement_intel.gold.build import load_gold
from procurement_intel.ingestion.run import RunStatus
from procurement_intel.search.embedder import Matrix, TextEncoder
from procurement_intel.search.index import build_embeddings
from procurement_intel.search.query import CANDIDATES, Filters, fuse, lexical_candidates

K = 10


@dataclass(frozen=True)
class Query:
    text: str
    relevant: frozenset[str]


@dataclass
class Scores:
    recall: list[float] = field(default_factory=list)
    mrr: list[float] = field(default_factory=list)
    ndcg: list[float] = field(default_factory=list)
    empty: int = 0

    def add(self, ranked: Sequence[str], relevant: frozenset[str]) -> None:
        top = list(ranked[:K])
        if not top:
            self.empty += 1
        hits = [doc in relevant for doc in top]
        self.recall.append(sum(hits) / min(len(relevant), K))
        self.mrr.append(next((1 / (i + 1) for i, hit in enumerate(hits) if hit), 0.0))
        dcg = sum(1 / math.log2(i + 2) for i, hit in enumerate(hits) if hit)
        ideal = sum(1 / math.log2(i + 2) for i in range(min(len(relevant), K)))
        self.ndcg.append(dcg / ideal)

    def summary(self) -> dict[str, float | int]:
        def mean(values: list[float]) -> float:
            return round(sum(values) / len(values), 4) if values else 0.0

        return {
            "recall@10": mean(self.recall),
            "mrr@10": mean(self.mrr),
            "ndcg@10": mean(self.ndcg),
            "queries_without_results": self.empty,
        }


def catalogue_queries(
    item_table: Path, *, min_relevant: int = 2, max_relevant: int = 50, limit: int = 200
) -> list[Query]:
    """Queries from the catalogue names of coded items (deterministic selection)."""
    rows = pq.read_table(
        item_table,
        columns=["procurement_id", "item_type", "catalog_pdm_name", "catalog_description"],
    ).to_pylist()
    relevant: dict[str, set[str]] = {}
    for row in rows:
        name = row["catalog_pdm_name"] if row["item_type"] == "material" else None
        name = name or (row["catalog_description"] if row["item_type"] == "service" else None)
        if name:
            relevant.setdefault(name.strip(), set()).add(row["procurement_id"])
    eligible = [
        Query(text, frozenset(docs))
        for text, docs in relevant.items()
        if min_relevant <= len(docs) <= max_relevant
    ]
    eligible.sort(key=lambda q: hashlib.sha256(q.text.encode()).hexdigest())
    return eligible[:limit]


def _dense_rank(
    query_vectors: Matrix, documents: Matrix, ids: Sequence[str]
) -> list[list[tuple[str, int, float]]]:
    scores = query_vectors @ documents.T
    ranked = []
    for row in scores:
        top = np.argsort(-row, kind="stable")[:CANDIDATES]
        ranked.append([(ids[i], rank + 1, float(row[i])) for rank, i in enumerate(top)])
    return ranked


def evaluate(
    data_root: Path,
    gold_run_id: str,
    conn: psycopg.Connection[Any],
    encoders: Sequence[Callable[[], TextEncoder]],
    *,
    limit: int = 200,
    progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    gold = load_gold(data_root, gold_run_id)
    if gold is None or gold.status is not RunStatus.SUCCEEDED:
        raise ValueError(f"Gold run {gold_run_id} is not a succeeded run")
    published = conn.execute(
        "SELECT gold_run_id FROM ops.publication WHERE status = 'published' "
        "ORDER BY publication_id DESC LIMIT 1"
    ).fetchone()
    if published is None or published[0] != gold_run_id:
        raise ValueError(f"Gold run {gold_run_id} is not the published run")
    queries = catalogue_queries(data_root / gold.outputs["fct_procurement_item"].path, limit=limit)
    if not queries:
        raise ValueError("no catalogue-labelled queries in this run (no coded items)")
    report: dict[str, Any] = {
        "gold_run_id": gold_run_id,
        "queries": len(queries),
        "relevant_per_query": round(sum(len(q.relevant) for q in queries) / len(queries), 2),
        "documents": gold.outputs["search_document"].rows,
        "methods": {},
    }
    lexical_runs, started = [], time.monotonic()
    for query in queries:
        lexical_runs.append(lexical_candidates(conn, query.text, Filters()))
    lexical_ms = (time.monotonic() - started) * 1000 / len(queries)
    lexical = Scores()
    for query, ranked in zip(queries, lexical_runs, strict=True):
        lexical.add([doc for doc, _, _ in ranked], query.relevant)
    report["methods"]["lexical"] = {**lexical.summary(), "mean_query_ms": round(lexical_ms, 2)}
    # One model in memory at a time: each is loaded, evaluated and released before the next.
    for load_encoder in encoders:
        encoder = load_encoder()
        model = encoder.model
        if progress:
            progress(f"embedding documents with {model.key}")
        manifest = build_embeddings(data_root, gold_run_id, encoder)
        table = pq.read_table(data_root / manifest.path, columns=["document_id", "embedding"])
        ids = table["document_id"].to_pylist()
        documents = np.asarray(table["embedding"].to_pylist(), dtype=np.float32)
        started = time.monotonic()
        query_vectors = np.vstack([encoder.embed_query(q.text) for q in queries])
        encode_ms = (time.monotonic() - started) * 1000 / len(queries)
        dense_runs = _dense_rank(query_vectors, documents, ids)
        dense, hybrid = Scores(), Scores()
        for query, ranked, lex in zip(queries, dense_runs, lexical_runs, strict=True):
            dense.add([doc for doc, _, _ in ranked], query.relevant)
            hybrid.add([hit.document_id for hit in fuse(lex, ranked)], query.relevant)
        report["methods"][f"dense:{model.key}"] = {
            **dense.summary(),
            "query_encoding_ms": round(encode_ms, 2),
            "documents_embedded": manifest.computed,
            "embedding_seconds": manifest.seconds,
        }
        report["methods"][f"hybrid:{model.key}"] = hybrid.summary()
        del encoder, documents, query_vectors
        gc.collect()
    return report
