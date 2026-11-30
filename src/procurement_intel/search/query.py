"""Retrieval over the ``serving`` schema: lexical, semantic and hybrid (RRF).

One implementation for the API and the benchmark (ADR 0010):

- lexical: ``websearch_to_tsquery`` on the accent-insensitive Portuguese configuration,
  ranked by ``ts_rank_cd`` (title weighted over body);
- semantic: cosine distance (``<=>``) between the query embedding and the documents';
- hybrid: Reciprocal Rank Fusion of the two candidate lists (``1 / (k + rank)``, k = 60),
  which needs no score calibration between the two rankings.

Filters (UF, modality, publication dates) are applied inside each candidate list.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any, Literal

import numpy as np
import psycopg
from psycopg import sql

Mode = Literal["lexical", "semantic", "hybrid"]
TEXT_SEARCH_CONFIG = "public.pt_unaccent"
RRF_K = 60
CANDIDATES = 100


@dataclass(frozen=True)
class Filters:
    uf: str | None = None
    modality: str | None = None
    published_from: date | None = None
    published_to: date | None = None

    def clause(self) -> tuple[sql.Composable, dict[str, Any]]:
        parts: list[sql.Composable] = []
        params: dict[str, Any] = {}
        if self.uf:
            parts.append(sql.SQL("p.uf = %(f_uf)s"))
            params["f_uf"] = self.uf
        if self.modality:
            parts.append(sql.SQL("p.modality_name = %(f_modality)s"))
            params["f_modality"] = self.modality
        if self.published_from:
            parts.append(sql.SQL("p.publication_date >= %(f_from)s"))
            params["f_from"] = self.published_from
        if self.published_to:
            parts.append(sql.SQL("p.publication_date <= %(f_to)s"))
            params["f_to"] = self.published_to
        if not parts:
            return sql.SQL("TRUE"), params
        return sql.SQL(" AND ").join(parts), params


@dataclass(frozen=True)
class Hit:
    document_id: str
    score: float
    lexical_rank: int | None
    semantic_rank: int | None


def vector_literal(vector: Sequence[float] | np.ndarray) -> str:
    return "[" + ",".join(f"{float(x):.7g}" for x in vector) + "]"


_LEXICAL = """
SELECT d.document_id,
       row_number() OVER (ORDER BY ts_rank_cd(d.tsv, q, 32) DESC, d.document_id) AS rank,
       ts_rank_cd(d.tsv, q, 32) AS score
FROM serving.search_document AS d
JOIN serving.procurement AS p ON p.procurement_id = d.procurement_id,
     websearch_to_tsquery({cfg}::regconfig, %(q)s) AS q
WHERE d.tsv @@ q AND {filters}
ORDER BY score DESC, d.document_id
LIMIT %(n)s
"""

_SEMANTIC = """
SELECT e.document_id,
       row_number() OVER (ORDER BY e.embedding <=> %(v)s::vector, e.document_id) AS rank,
       1 - (e.embedding <=> %(v)s::vector) AS score
FROM serving.search_embedding AS e
JOIN serving.search_document AS d ON d.document_id = e.document_id
JOIN serving.procurement AS p ON p.procurement_id = d.procurement_id
WHERE {filters}
ORDER BY e.embedding <=> %(v)s::vector, e.document_id
LIMIT %(n)s
"""


def _run(
    conn: psycopg.Connection[Any], template: str, filters: Filters, params: dict[str, Any]
) -> list[tuple[str, int, float]]:
    where, filter_params = filters.clause()
    statement = sql.SQL(template).format(cfg=sql.Literal(TEXT_SEARCH_CONFIG), filters=where)
    rows = conn.execute(statement, {**params, **filter_params}).fetchall()
    return [(str(r[0]), int(r[1]), float(r[2])) for r in rows]


def lexical_candidates(
    conn: psycopg.Connection[Any], text: str, filters: Filters, n: int = CANDIDATES
) -> list[tuple[str, int, float]]:
    """(document_id, rank, score) of the ``n`` best full-text matches."""
    return _run(conn, _LEXICAL, filters, {"q": text, "n": n})


def semantic_candidates(
    conn: psycopg.Connection[Any],
    vector: Sequence[float] | np.ndarray,
    filters: Filters,
    n: int = CANDIDATES,
) -> list[tuple[str, int, float]]:
    """(document_id, rank, cosine similarity) of the ``n`` nearest documents."""
    return _run(conn, _SEMANTIC, filters, {"v": vector_literal(vector), "n": n})


def fuse(
    lexical: Sequence[tuple[str, int, float]],
    semantic: Sequence[tuple[str, int, float]],
    *,
    k: int = RRF_K,
) -> list[Hit]:
    """Reciprocal Rank Fusion; ties broken by document id for determinism."""
    lex = {doc: rank for doc, rank, _ in lexical}
    sem = {doc: rank for doc, rank, _ in semantic}
    scores = {
        doc: (1 / (k + lex[doc]) if doc in lex else 0.0)
        + (1 / (k + sem[doc]) if doc in sem else 0.0)
        for doc in lex.keys() | sem.keys()
    }
    ordered = sorted(scores, key=lambda doc: (-scores[doc], doc))
    return [Hit(doc, scores[doc], lex.get(doc), sem.get(doc)) for doc in ordered]


def search(
    conn: psycopg.Connection[Any],
    text: str,
    *,
    mode: Mode,
    query_vector: Sequence[float] | np.ndarray | None = None,
    filters: Filters | None = None,
    limit: int = 20,
    candidates: int = CANDIDATES,
) -> list[Hit]:
    filters = filters or Filters()
    lexical: list[tuple[str, int, float]] = []
    semantic: list[tuple[str, int, float]] = []
    if mode in ("lexical", "hybrid"):
        lexical = lexical_candidates(conn, text, filters, candidates)
    if mode in ("semantic", "hybrid"):
        if query_vector is None:
            raise ValueError(f"{mode} search needs a query embedding")
        semantic = semantic_candidates(conn, query_vector, filters, candidates)
    if mode == "lexical":
        return [Hit(d, s, r, None) for d, r, s in lexical[:limit]]
    if mode == "semantic":
        return [Hit(d, s, None, r) for d, r, s in semantic[:limit]]
    return fuse(lexical, semantic)[:limit]
