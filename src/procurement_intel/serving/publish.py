"""`procintel publish`: one Gold run into the PostgreSQL ``serving`` schema, atomically.

1. Apply pending ``ops`` migrations (Alembic).
2. Create ``serving_next_<n>`` and, for every Gold mart, a table whose columns follow the
   mart's Parquet schema (the Gold contract), then load it with ``COPY``.
3. Add primary keys and indexes; full-text and vector columns on ``search_document``.
4. Check that every table holds exactly the rows the Gold manifest declares.
5. In one transaction: rename ``serving`` aside, rename the new schema to ``serving`` and
   record the publication in ``ops.publication``; then drop the old schema.

Any failure drops the new schema and records a failed publication: readers keep seeing the
previous complete publication, never a partial one (ADR 0009).
"""

import json
import logging
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg import sql

from procurement_intel.gold.build import GoldManifest, load_gold
from procurement_intel.ingestion.http import WallClock, utc_now
from procurement_intel.ingestion.run import RunStatus
from procurement_intel.serving import SERVING_SCHEMA
from procurement_intel.serving.config import ServingSettings

type VectorIndex = Literal["exact", "hnsw"]

logger = logging.getLogger(__name__)

MIGRATIONS = Path(__file__).parent / "migrations"
TEXT_SEARCH_CONFIG = "public.pt_unaccent"


@dataclass(frozen=True)
class TableSpec:
    mart: str  # Gold model (Parquet file stem)
    primary_key: tuple[str, ...] | None
    indexes: tuple[str, ...] = ()  # SQL after "ON <table>", e.g. "(procurement_id)"


TABLES: dict[str, TableSpec] = {
    "procurement": TableSpec(
        "fct_procurement",
        ("procurement_id",),
        ("(publication_at DESC)", "(buyer_id)", "(uf)", "(modality_name)"),
    ),
    "procurement_item": TableSpec("fct_procurement_item", ("item_id",), ("(procurement_id)",)),
    "award": TableSpec(
        "fct_award", ("award_id",), ("(procurement_id)", "(supplier_id)", "(item_id)")
    ),
    "contract": TableSpec("fct_contract", ("contract_id",), ("(procurement_id)", "(supplier_id)")),
    "buyer": TableSpec("dim_buyer", ("buyer_id",), ("(entity_cnpj)",)),
    "supplier": TableSpec(
        "dim_supplier", ("supplier_id",), ("(cnpj)", "USING gin (name gin_trgm_ops)")
    ),
    "price_reference": TableSpec(
        "price_reference", ("price_group_id",), ("(basis, group_key, unit_normalized)",)
    ),
    "award_price_position": TableSpec("award_price_position", ("award_id",)),
    "signal": TableSpec(
        "signal",
        ("signal_id",),
        ("(procurement_id)", "(supplier_id)", "(buyer_id)", "(signal_type, severity)"),
    ),
    "monthly_summary": TableSpec("agg_monthly", None, ("(month)",)),
    "search_document": TableSpec("search_document", ("document_id",), ("USING gin (tsv)",)),
    "source_provenance": TableSpec("source_provenance", None, ("(entity_type, canonical_id)",)),
}


class PublicationError(Exception):
    """The Gold run cannot be published, or its loaded tables did not check out."""


def postgres_type(dtype: pa.DataType) -> str:
    if getattr(dtype, "extension_name", None) == "arrow.json":
        return "jsonb"  # DuckDB JSON values (signal evidence)
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return "text"
    if pa.types.is_boolean(dtype):
        return "boolean"
    if pa.types.is_int64(dtype) or pa.types.is_uint32(dtype):
        return "bigint"
    if pa.types.is_integer(dtype):
        return "integer"
    if pa.types.is_floating(dtype):
        return "double precision"
    if pa.types.is_decimal(dtype):
        return f"numeric({dtype.precision},{dtype.scale})"
    if pa.types.is_date(dtype):
        return "date"
    if pa.types.is_timestamp(dtype):
        return "timestamptz" if dtype.tz else "timestamp"
    raise PublicationError(f"no PostgreSQL type for Arrow {dtype}")


def apply_migrations(settings: ServingSettings) -> None:
    from alembic import command
    from alembic.config import Config

    config = Config()
    config.set_main_option("script_location", str(MIGRATIONS))
    config.attributes["url"] = settings.sqlalchemy_url()
    command.upgrade(config, "head")


def _rows(path: Path) -> Iterator[tuple[Any, ...]]:
    parquet = pq.ParquetFile(path)
    for batch in parquet.iter_batches(batch_size=10_000):
        columns = [column.to_pylist() for column in batch.columns]
        yield from zip(*columns, strict=True)


def _create_and_load(
    conn: psycopg.Connection[Any], schema: str, table: str, spec: TableSpec, path: Path
) -> int:
    arrow_schema = pq.read_schema(path)
    columns = [(field.name, postgres_type(field.type)) for field in arrow_schema]
    target = sql.Identifier(schema, table)
    definition = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(name), sql.SQL(kind)) for name, kind in columns
    )
    conn.execute(sql.SQL("CREATE TABLE {} ({})").format(target, definition))
    names = sql.SQL(", ").join(sql.Identifier(name) for name, _ in columns)
    copy_sql = sql.SQL("COPY {} ({}) FROM STDIN").format(target, names)
    count = 0
    with conn.cursor() as cursor, cursor.copy(copy_sql) as copy:
        for row in _rows(path):
            copy.write_row(row)
            count += 1
    return count


def _finish_table(conn: psycopg.Connection[Any], schema: str, table: str, spec: TableSpec) -> None:
    target = sql.Identifier(schema, table)
    if table == "search_document":
        conn.execute(
            sql.SQL(
                "ALTER TABLE {} ADD COLUMN tsv tsvector GENERATED ALWAYS AS ("
                "setweight(to_tsvector({cfg}::regconfig, coalesce(title, '')), 'A') || "
                "setweight(to_tsvector({cfg}::regconfig, coalesce(body, '')), 'B')) STORED"
            ).format(target, cfg=sql.Literal(TEXT_SEARCH_CONFIG))
        )
    if spec.primary_key:
        conn.execute(
            sql.SQL("ALTER TABLE {} ADD PRIMARY KEY ({})").format(
                target, sql.SQL(", ").join(sql.Identifier(c) for c in spec.primary_key)
            )
        )
    for index in spec.indexes:
        conn.execute(sql.SQL("CREATE INDEX ON {} " + index).format(target))
    conn.execute(sql.SQL("ANALYZE {}").format(target))


def _load_embeddings(
    conn: psycopg.Connection[Any],
    schema: str,
    path: Path | None,
    dim: int | None,
    index: VectorIndex,
) -> int:
    """``search_embedding`` always exists; it is empty when the run has no embeddings."""
    target = sql.Identifier(schema, "search_embedding")
    kind = sql.SQL("vector({})").format(sql.Literal(dim)) if dim else sql.SQL("vector")
    conn.execute(
        sql.SQL("CREATE TABLE {} (document_id text PRIMARY KEY, embedding {} NOT NULL)").format(
            target, kind
        )
    )
    if path is None:
        return 0
    count = 0
    copy_sql = sql.SQL("COPY {} (document_id, embedding) FROM STDIN").format(target)
    with conn.cursor() as cursor, cursor.copy(copy_sql) as copy:
        for document_id, _, vector in _rows(path):
            copy.write_row((document_id, "[" + ",".join(repr(float(x)) for x in vector) + "]"))
            count += 1
    conn.execute(
        sql.SQL("ALTER TABLE {} ADD FOREIGN KEY (document_id) REFERENCES {} (document_id)").format(
            target, sql.Identifier(schema, "search_document")
        )
    )
    if index == "hnsw":
        conn.execute(
            sql.SQL("CREATE INDEX ON {} USING hnsw (embedding vector_cosine_ops)").format(target)
        )
    conn.execute(sql.SQL("ANALYZE {}").format(target))
    return count


def _record(
    conn: psycopg.Connection[Any],
    gold: GoldManifest,
    *,
    status: str,
    started_at: datetime,
    finished_at: datetime,
    counts: dict[str, int],
    error: str | None,
    embedding_model: str | None,
) -> int:
    row = conn.execute(
        "INSERT INTO ops.publication (gold_run_id, silver_run_id, gold_version, kind, status, "
        "started_at, finished_at, row_counts, error, embedding_model) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING publication_id",
        (
            gold.gold_run_id,
            gold.silver_run_id,
            gold.gold_version,
            gold.kind,
            status,
            started_at,
            finished_at,
            json.dumps(counts, sort_keys=True),
            error,
            embedding_model,
        ),
    ).fetchone()
    if row is None:  # pragma: no cover - INSERT ... RETURNING always returns the row
        raise PublicationError("publication was not recorded")
    return int(row[0])


@dataclass(frozen=True)
class Publication:
    publication_id: int
    gold_run_id: str
    row_counts: dict[str, int]
    seconds: float


def publish(
    data_root: Path,
    gold_run_id: str,
    settings: ServingSettings,
    *,
    embeddings: Path | None = None,
    embedding_model: str | None = None,
    embedding_dim: int | None = None,
    vector_index: VectorIndex = "exact",
    wall_clock: WallClock = utc_now,
) -> Publication:
    """Publish a succeeded Gold run (and, optionally, the embeddings of its search documents,
    ``embeddings`` = their Parquet file); raise ``PublicationError`` (nothing changes) otherwise."""
    if (embeddings is None) != (embedding_model is None):
        raise PublicationError("embeddings and their model are given together")
    gold = load_gold(data_root, gold_run_id)
    if gold is None or gold.status is not RunStatus.SUCCEEDED:
        raise PublicationError(f"Gold run {gold_run_id} is not a succeeded run")
    missing = sorted(spec.mart for spec in TABLES.values() if spec.mart not in gold.outputs)
    if missing:
        raise PublicationError(f"Gold run {gold_run_id} lacks {', '.join(missing)}")
    apply_migrations(settings)
    started_at, started = wall_clock(), time.monotonic()
    staging = f"{SERVING_SCHEMA}_next_{int(started * 1000)}"
    counts: dict[str, int] = {}
    # Autocommit: each ``conn.transaction()`` block below is one real transaction.
    with psycopg.connect(autocommit=True, **settings.conninfo()) as conn:  # type: ignore[arg-type]
        try:
            with conn.transaction():
                conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(staging)))
                for table, spec in TABLES.items():
                    output = gold.outputs[spec.mart]
                    loaded = _create_and_load(conn, staging, table, spec, data_root / output.path)
                    if loaded != output.rows:
                        raise PublicationError(
                            f"{table}: loaded {loaded} rows, Gold declares {output.rows}"
                        )
                    _finish_table(conn, staging, table, spec)
                    counts[table] = loaded
                embedded = _load_embeddings(conn, staging, embeddings, embedding_dim, vector_index)
                if embeddings is not None and embedded != counts["search_document"]:
                    raise PublicationError(
                        f"search_embedding: {embedded} vectors for "
                        f"{counts['search_document']} documents"
                    )
                counts["search_embedding"] = embedded
            with conn.transaction():
                retired = f"{SERVING_SCHEMA}_retired_{int(started * 1000)}"
                exists = conn.execute(
                    "SELECT 1 FROM pg_namespace WHERE nspname = %s", (SERVING_SCHEMA,)
                ).fetchone()
                if exists:
                    conn.execute(
                        sql.SQL("ALTER SCHEMA {} RENAME TO {}").format(
                            sql.Identifier(SERVING_SCHEMA), sql.Identifier(retired)
                        )
                    )
                conn.execute(
                    sql.SQL("ALTER SCHEMA {} RENAME TO {}").format(
                        sql.Identifier(staging), sql.Identifier(SERVING_SCHEMA)
                    )
                )
                publication_id = _record(
                    conn,
                    gold,
                    status="published",
                    started_at=started_at,
                    finished_at=wall_clock(),
                    counts=counts,
                    error=None,
                    embedding_model=embedding_model,
                )
            conn.execute(
                sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(retired))
            )
        except (psycopg.Error, PublicationError, pa.ArrowException) as exc:
            conn.execute(
                sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(staging))
            )
            _record(
                conn,
                gold,
                status="failed",
                started_at=started_at,
                finished_at=wall_clock(),
                counts=counts,
                error=f"{type(exc).__name__}: {exc}",
                embedding_model=embedding_model,
            )
            raise PublicationError(f"publication of {gold_run_id} failed: {exc}") from exc
    seconds = round(time.monotonic() - started, 3)
    logger.info(
        "serving.published",
        extra={"gold_run_id": gold_run_id, "publication_id": publication_id, "seconds": seconds},
    )
    return Publication(publication_id, gold_run_id, counts, seconds)
