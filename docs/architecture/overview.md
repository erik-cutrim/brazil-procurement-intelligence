# Architecture overview (Stages 1–5)

This describes what is implemented now. Later stages extend it through ADRs.

## Shape

One repository, one deployable stack, separated into modules rather than services
([ADR 0001](../adr/0001-modular-monolith.md)):

| Path | Module | Language |
|---|---|---|
| `src/procurement_intel` | shared library: JSON logging, `procintel` CLI, ingestion (extra `ingestion`), Silver (extra `silver`: PySpark) | Python 3.13 |
| `spark/jobs` | thin batch entrypoints for the Silver build and its quality report | Python 3.13 |
| `apps/api` | HTTP API, package `app`, depends on `procurement_intel` | Python 3.13 / FastAPI |
| `apps/web` | web application | TypeScript / Next.js |

The Python side is a single uv workspace: the root project `procurement-intel` and the
member `apps/api` (`procurement-intel-api`) share one `uv.lock`. The API image installs
only `procurement-intel-api` and its dependencies (no dev tools, no ingestion or Silver
extras: no pyarrow, no PySpark).

## Runtime topology

Compose project `brazil-procurement-intelligence`:

| Service | Image | Networks | Host port |
|---|---|---|---|
| `caddy` | `caddy:2.11.4-alpine` (pinned by digest) | `edge` | `127.0.0.1:${GATEWAY_PORT:-18080}` → 80 |
| `api` | built from `infra/docker/api.Dockerfile` | `edge`, `data` | none |
| `web` | built from `infra/docker/web.Dockerfile` (Next.js standalone) | `edge` | none |
| `postgres` | `pgvector/pgvector:0.8.6-pg18-trixie` (pinned by digest) | `data` (internal) | none |

Routing in the gateway (`infra/caddy/Caddyfile`): `/api/*` → `api:8000`, everything else
→ `web:3000`. The web app does not call the API server-side yet.

Start-up order is enforced with health checks: `postgres` (`pg_isready` over TCP) →
`api` (`/api/v1/health/live`) and `web` (`/`) → `caddy` (`/api/v1/health/live` through
itself). `make serve` waits for all four to be healthy.

## Data

- PostgreSQL 18 is the serving datastore ([ADR 0002](../adr/0002-postgresql-serving-datastore.md)).
- The `vector` extension is created on first initialisation by
  `infra/docker/postgres/initdb/001-extensions.sql` ([ADR 0003](../adr/0003-pgvector-in-postgresql.md)).
- Data lives in the named volume `brazil-procurement-intelligence_postgres_data`
  mounted at `/var/lib/postgresql` (PostgreSQL 18 images use `PGDATA=/var/lib/postgresql/18/docker`).
- No application schema or migrations exist yet.

## Two Caddy instances

The VPS already runs a host-level Caddy on 80/443 for other applications
([ADR 0004](../adr/0004-caddy-gateway-on-shared-vps.md)):

- **Caddy container (this repo)**: the stack's gateway and single entry point. HTTP only,
  loopback only, admin API off.
- **Caddy on the host**: public TLS and reverse proxy for the whole VPS. It is not
  modified in Stage 1; `/etc/caddy/Caddyfile` stays untouched.

Public exposure (a site block on the host Caddy pointing at `127.0.0.1:18080`) is planned
for Stage 8.

## Configuration

Environment variables, documented in `.env.example`. The API reads them through a typed
`pydantic-settings` model (`apps/api/app/config.py`); the database password is required
and has no default. Logs are JSON lines on stdout; Docker keeps at most 3 × 10 MB per
container.

## Batch ingestion (Stage 2)

`procintel` runs on the host through uv. It opens no port and is not part of the compose
stack ([ADR 0005](../adr/0005-file-based-ingestion-state.md)).

```
PNCP domain table ──► active modalidades
        │
        ▼  for each publication window (1 day) × modalidade
GET /api/consulta/v1/contratacoes/publicacao (pages of 50)
        │  envelope contract (malformed → run fails)       every response ──► Raw (atomic, immutable,
        ▼  procurement contract (invalid → not enriched)                        SHA-256, forensic meta)
per valid procurement: /itens (pages) → /resultados (items with temResultado) → /contratos (pages)
        │  unexpected status (e.g. child 4xx) → run fails, answer kept in Raw errors/, resume re-asks
        │
        ▼  checkpoint after every listing page; manifest at the end; watermark only for
           succeeded, full-scope incremental runs
procintel bronze pncp ──► contracts per record ──► Bronze Parquet/ZSTD  +  quarantine Parquet
                                                   (drift counted in the manifest)
procintel quality check ──► checksums, ZSTD, schema, counts, provenance, keys, references
```

| Module (`src/procurement_intel/ingestion/`) | Responsibility |
|---|---|
| `http.py` | shared async client: timeouts, retry policy, backoff + jitter, Retry-After, concurrency, pacing, request metrics |
| `raw.py` | request fingerprint, immutable Raw store, fetch-through-Raw (reuse on resume), rejected answers kept under `errors/` |
| `files.py` | atomic writes, SHA-256, canonical JSON for hashes |
| `engine.py` | shared run lifecycle (`execute_run`) and the resumable listing + enrichment loop (`ListingIngestion`) |
| `contracts.py` / `bronze_common.py` / `quality.py` | shared contract policy, Bronze mechanics (quarantine, de-duplication, ZSTD writes), per-run checks |
| `run.py` / `state.py` | run manifest; checkpoint and watermark |
| `fixtures.py` | offline transport answering from fixture files (sample and tests) |
| `pncp/contracts.py` | executable source contracts, natural keys, drift, quarantine violations |
| `pncp/client.py` | the official endpoints as request specs |
| `pncp/pipeline.py` | discovery, enrichment, resume, watermark |
| `pncp/bronze.py` / `pncp/quality.py` / `pncp/sample.py` | Bronze build, run checks, offline sample |

## Compras.gov.br (Stage 3)

The same engine drives three API streams and one file-import path:

```
modern (Lei 14.133): 13 documented modalidades × publication day
  GET 1_consultarContratacoes_PNCP_14133 (final date sent +1: it is exclusive)
  per idCompra: 2.1_…Itens…_Id, and 3.1_…Resultado…_Id when a result is announced
  -> watermark (publication date) for succeeded, full-scope incremental runs only, up to the
     newest publication day with records (trailing empty days are read again by the next run)
legacy: 1_consultarLicitacao (pertence14133=false) × window; per id_compra: 2.1_consultarItemLicitacao_Id
catalogues: 4_consultarItemMaterial / 6_consultarItemServico, all pages or codes (snapshot, no watermark)
CSV: one official file -> copied into Raw (SHA-256) -> header check -> explicit column mapping
procintel bronze compras -> 7 source-aligned entities (same columns for API and CSV rows)
```

| Module (`src/procurement_intel/ingestion/comprasgov/`) | Responsibility |
|---|---|
| `contracts.py` | executable contracts (API field names), identity checks, `_Id` completeness |
| `endpoints.py` | official endpoints and the documented modalidade codes |
| `pipeline.py` | the modern, legacy and catalogue streams on the shared engine |
| `csv_import.py` | bounded import of official CSV files, header check, column mapping |
| `bronze.py` / `quality.py` | Bronze build (API and CSV) and run checks |

## CNPJ registry (Stage 4)

```
Receita Federal share (WebDAV) ──PROPFIND──► releases, files (size, ETag)
        │ GET (+Range/If-Range resume)
        ▼
raw/source=cnpj/release=<YYYY-MM>/<File>.zip (+ .meta.json: SHA-256, ETag, member)
        │
eligible procurement Bronze runs ──► scope: referenced CNPJs (PJ suppliers, buyer entities)
        │
        ▼  Arrow CSV stream per zip (latin-1, quoted), filter by root / CNPJ / head office
bronze/source=cnpj/scan_id=<id>/entity=<companies|establishments|simples|domain tables>
        │  quarantine (malformed lines), coverage, scope digest
        ▼
Silver build (--cnpj-scan) ──► company (cnpj_root:<8>), establishment (cnpj:<14>)
```

| Module | Responsibility |
|---|---|
| `ingestion/cnpj/layout.py` | official column order, datasets read, columns kept |
| `ingestion/cnpj/share.py` | WebDAV listing (`defusedxml`), resumable size-checked downloads |
| `ingestion/cnpj/pipeline.py` | release download into Raw, evidence and release manifest |
| `ingestion/cnpj/scope.py` | CNPJs referenced by procurement Bronze runs |
| `ingestion/cnpj/bronze.py` | streaming scan, minimisation, quarantine, coverage |
| `silver/registry.py` | typing, labels, embedded-CPF removal, `company`/`establishment` |

## Silver (Stage 3)

`procintel silver build` (or `spark/jobs/silver_build.py`) runs Spark 4.0.4 in local mode
inside the CLI process ([ADR 0006](../adr/0006-local-batch-spark-for-silver.md)):

```
eligible Bronze runs (succeeded, quality-checked, full scope, not sample)
   │ latest version of each source record across runs
   ▼
canonical keys (PNCP control number / item number / result sequence; else source-local keys)
   │ PNCP precedence, Compras.gov.br fills nulls, conflicts counted, identity conflicts gated
   ▼
procurement, procurement_item, award_result, contract, supplier, buyer, catalog_item,
source_provenance ──► silver/_staging ──► gates ──► silver/run_id=<id> | silver/_rejected
                                             └──► quality/silver/run_id=<id>/report.json
```

Schema version `silver-v2` carries the descriptive fields later stages search and
aggregate on: the procurement object and complementary information, dispute mode, legal
basis, price-registration flag, estimated and awarded totals and the proposal closing time;
the buyer's municipality, IBGE code, sphere and power; the contract's object and type. They
follow the same precedence as every shared field (PNCP first, Compras.gov.br fills nulls,
differences reported as conflicts; texts are compared in normalized form).

| Module (`src/procurement_intel/silver/`) | Responsibility |
|---|---|
| `schemas.py` | Silver schemas (`SCHEMA_VERSION`) |
| `inputs.py` | input eligibility (production vs sample) |
| `transform.py` | canonical keys and IDs, precedence, conflicts, provenance ([ADR 0007](../adr/0007-cross-source-identity-and-provenance.md)) |
| `quality.py` | gates, metrics and logical digests |
| `build.py` / `spark.py` | staging, promotion, manifest and report; the local Spark session |

`procintel pipeline sample` (`src/procurement_intel/sample.py`) runs all of the above
offline from synthetic fixtures.

## Gold and publication (Stage 5)

```
silver/run_id=<id>/entity=*/*.parquet
        │  dbt build (DuckDB in-process): staging views → intermediate → external Parquet marts
        │  + data tests (keys, relationships, accepted values, units, signal references)
        ▼
gold/_staging/run_id=<g> ──all passed──► gold/run_id=<g>/<mart>.parquet  (else gold/_rejected)
        │  procintel publish --gold-run <g>
        ▼
PostgreSQL: serving_next_<n> ← CREATE TABLE (from Parquet schema) + COPY + keys/indexes/tsvector
        │  row counts = Gold manifest?  ── no ──► drop serving_next_<n>, ops.publication 'failed'
        ▼ yes, one transaction
serving_next_<n> → serving   (previous serving renamed aside, then dropped) + ops.publication
```

| Path | Responsibility |
|---|---|
| `transform/gold/` | dbt project: sources over one Silver run, marts, signal rules (vars), data tests |
| `src/procurement_intel/gold/build.py` | dbt invocation (`dbtRunner`), run_results summary, promotion |
| `src/procurement_intel/serving/publish.py` | table creation from the Gold contract, COPY, indexes, checks, swap |
| `src/procurement_intel/serving/migrations/` | Alembic: `ops` schema, extensions, `public.pt_unaccent` |

## CI

CI runs lint, types, the unit/contract/Silver tests (local Spark on Temurin 17), the
offline sample pipeline, the per-run Bronze checks and the Silver gate. It never calls PNCP
or Compras.gov.br and never downloads CSV files. `make source-smoke-pncp` and
`make source-smoke-compras` are the manual live checks.
