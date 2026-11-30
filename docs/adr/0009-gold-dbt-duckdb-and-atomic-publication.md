# ADR 0009: Gold with dbt on DuckDB, published by an atomic schema swap

- Status: accepted
- Date: 2026-11-30

## Context

Silver holds canonical entities. The API needs denormalised, query-shaped tables
(procurement with its buyer and counts, awards with their item and price position, robust
price references, review signals, monthly aggregates and search documents), and readers must
never see a half-loaded database. Online requests must never require Spark.

## Decision

**Gold is a dbt project on DuckDB** (`transform/gold`, dbt-core 1.12, dbt-duckdb 1.11,
DuckDB 1.5). Sources are the Parquet files of one promoted Silver run
(`read_parquet(..., hive_partitioning = false)`); marts are written as external Parquet
files. DuckDB runs inside the batch process: no service, no cluster, no extra datastore.
`dbt build` runs models and data tests in dependency order (keys unique and not null,
relationships, accepted values, positive amounts, price groups never mixing units, signals
pointing at existing rows). `procintel gold build` promotes the run only when every model and
test passed; otherwise it is kept under `gold/_rejected/` with dbt's `run_results.json`.

**Signal rules are SQL in the same project**, with their thresholds as dbt variables
(`dbt_project.yml`) and the method in `docs/methodology.md`. Explanations are templated
from the evidence columns; no generated text.

**Publication swaps a complete schema.** `procintel publish --gold-run <id>`:

1. applies pending Alembic migrations (`ops` schema, `vector`/`unaccent`/`pg_trgm`, the
   `public.pt_unaccent` text search configuration);
2. creates `serving_next_<n>`, one table per mart with columns derived from the mart's
   Parquet schema (the Gold contract), and loads each with `COPY`;
3. adds primary keys, indexes, the generated `tsvector` of `search_document`, then `ANALYZE`;
4. checks that every table holds exactly the rows the Gold manifest declares;
5. in one transaction renames `serving` aside, renames the new schema to `serving` and
   inserts the row in `ops.publication`; then drops the old schema.

A failure at any step drops the new schema and records a failed publication; the live
schema is never modified in place. The serving tables are not migrated: each publication
recreates them, so the only migrated objects are `ops` and the database setup.

Batch commands reach PostgreSQL directly only in development (`docker-compose.dev.yml`
publishes it on loopback). In deployment, publication runs as a one-off container on the
internal `data` network.

## Consequences

- A publication costs a full reload (seconds to minutes at this project's scale) and needs
  twice the table space briefly; in exchange readers always see one consistent Gold run.
- The API depends on the Gold contract (`GOLD_VERSION`); a column change in a mart is a
  contract change for the API and its tests.
- dbt and DuckDB stay out of the API image (`gold` extra).
