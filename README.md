# Brazil Procurement Intelligence

Brazil Procurement Intelligence aims to turn Brazilian public procurement open
data into a searchable, analysable and traceable dataset, where every served
fact can be traced back to its official source.

## Status: Stage 5 — Gold marts and the PostgreSQL serving schema

- **Stage 1 (done):** toolchains, a minimal API and web app, PostgreSQL with
  pgvector, a local gateway, quality gates and CI.
- **Stage 2 (done):** a batch CLI (`procintel`) that reads the official PNCP
  API into a local, file-based **Raw** layer and a typed **Bronze** layer
  (Parquet/ZSTD), with executable source contracts, quarantine, run manifests,
  checkpoints and a watermark.
- **Stage 3 (done):** Compras.gov.br (Lei 14.133 API, a bounded federal legacy slice,
  CATMAT/CATSER catalogues and the official CSV files) into Raw/Bronze on the same engine,
  and a **canonical Silver** layer built with local batch Spark: PNCP and Compras.gov.br
  merged only by reliable keys, detailed provenance, quality gates and a report.
- **Stage 4 (done):** Receita Federal's CNPJ open data. Monthly releases are downloaded
  into Raw (resumable, checksummed), scanned for the CNPJs the procurement data references,
  and joined in Silver as `company` and `establishment` (status, activity start, CNAE, size,
  Simples/MEI), with data minimisation and no CPF in any Silver name
  ([ADR 0008](docs/adr/0008-cnpj-registry-enrichment.md)).
- **Stage 5 (this stage):** a **Gold** layer built with dbt on DuckDB over one Silver run
  (denormalised marts, robust price references per comparable group, review signals with
  their evidence, search documents), tested by `dbt build`, and an **atomic publication**
  into PostgreSQL: a complete new schema is loaded, checked and swapped in one transaction
  ([ADR 0009](docs/adr/0009-gold-dbt-duckdb-and-atomic-publication.md),
  [methodology](docs/methodology.md)).

The API and web app do not serve procurement data yet.

## Architecture

A modular monolith in one repository ([ADR 0001](docs/adr/0001-modular-monolith.md)).

Serving stack (Stage 1):

```
 host 127.0.0.1:18080
        │
   ┌────▼─────┐  /api/*   ┌──────────────┐        ┌───────────────────────┐
   │  caddy   ├──────────►│ api (FastAPI)├───────►│ postgres 18 + pgvector│
   │ gateway  │           └──────────────┘  data  └───────────────────────┘
   │          │  /*       ┌──────────────┐ network (internal, no host port)
   │          ├──────────►│ web (Next.js)│
   └──────────┘  edge     └──────────────┘
                 network
```

Batch data pipeline (local CLI; [ADR 0005](docs/adr/0005-file-based-ingestion-state.md),
[ADR 0006](docs/adr/0006-local-batch-spark-for-silver.md), [ADR 0007](docs/adr/0007-cross-source-identity-and-provenance.md)):

```
PNCP API ─────────────┐                                                        ┌─► Bronze pncp (Parquet/ZSTD)
Compras.gov.br API ───┼─GET─► shared HTTP client ─► Raw (as received) ─► contracts ─┤   + quarantine
Compras.gov.br CSV ───┘ (import: file copied + SHA-256)                        └─► Bronze comprasgov
                                              run manifests, checkpoints, watermarks │
                                                                                     ▼
              eligible runs only ─► local Spark (local[2], no UI) ─► Silver staging ─► quality gates
                                                                          │ pass            │ fail
                                                                   silver/run_id=…   silver/_rejected/…
                                                                   + report.json     + report.json
```

- **api**: FastAPI, Python 3.13, `/api/v1` health and version endpoints.
- **web**: Next.js (App Router, TypeScript strict), a single placeholder page.
- **postgres**: PostgreSQL 18 with the `vector` extension enabled ([ADR 0002](docs/adr/0002-postgresql-serving-datastore.md), [ADR 0003](docs/adr/0003-pgvector-in-postgresql.md)).
- **caddy**: the stack's gateway, HTTP only, published on loopback. Public TLS
  is handled by the VPS-level Caddy ([ADR 0004](docs/adr/0004-caddy-gateway-on-shared-vps.md)).
- **procintel**: batch CLI, run on the host through uv. It is not a network service.
  Silver runs Spark inside that process (Java 17); there is no Spark service.

More detail: [docs/architecture/overview.md](docs/architecture/overview.md).

## Prerequisites

| Tool | Version | Notes |
|---|---|---|
| Docker Engine + Compose plugin | Compose v2+ | runs the serving stack |
| uv | 0.12.17 | enforced by `required-version` in `pyproject.toml` |
| Python | 3.13.15 | installed and managed by uv (`.python-version`); the system Python is not used |
| Node.js + npm | 22.22.x (`.nvmrc`) | web app tooling |
| Java (JDK) | 17 or 21 | only for the Silver layer (local Spark 4.0.4); `make spark-check` |
| GNU Make, curl, openssl | any recent | used by the Makefile and scripts |

Install uv from its official installer, pinned to the release:
`curl -LsSf https://astral.sh/uv/0.12.17/install.sh | sh`

## Quick start

```bash
make bootstrap         # uv sync --locked (incl. ingestion extra), npm ci, .env with a random DB password
make serve             # build and start the stack; waits until every service is healthy
make smoke             # web, API liveness and API readiness through the gateway
make pipeline-sample   # offline pipeline from fixtures: PNCP + Compras.gov.br -> Bronze -> Spark Silver
```

Then open <http://127.0.0.1:18080>.

| Target | What it does |
|---|---|
| `make lint` | Ruff lint + format check, mypy (strict), ESLint, TypeScript check |
| `make test` | pytest: unit, contract and Silver tests (offline, local Spark, no database, no network) |
| `make pipeline-sample` | deterministic offline sample of the whole pipeline, Silver included (writes to `data/sample/`) |
| `make ingest-pncp` | incremental PNCP ingestion + Bronze + checks; first run needs `FROM=YYYY-MM-DD` |
| `make ingest-compras` | incremental Compras.gov.br (Lei 14.133) ingestion + Bronze + checks; first run needs `FROM=` |
| `make ingest-compras-catalog` | full CATMAT (`KIND=material`) or CATSER (`KIND=service`) snapshot + Bronze + checks |
| `make silver` | Silver run from every eligible Bronze run (`spark/jobs/silver_build.py`) |
| `make silver-quality` | gates of a Silver run (`SILVER_RUN_ID=`) |
| `make spark-check` | start local Spark once; report Spark, Java and Python versions; confirm no UI |
| `make source-smoke-pncp` | tiny **live** PNCP check (1 day, 1 modalidade, 3 procurements, ≤150 requests) |
| `make source-smoke-compras` | tiny **live** Compras.gov.br check (Lei 14.133 ≤20 requests, legacy ≤10, 1 catalogue page) |
| `make web-build` | Next.js production build |
| `make db-check` | PostgreSQL version, pgvector version and a vector query, inside the container |
| `make ps` / `make logs` | container status / recent logs |
| `make stop` | stop and remove this project's containers; **the database volume is kept** |

To also delete the local database: `docker compose down --volumes` (irreversible).

## PNCP ingestion

```bash
uv run procintel ingest pncp --from 2026-09-18 --to 2026-09-18   # explicit range (backfill-style)
uv run procintel ingest pncp --incremental --from 2026-09-01      # first incremental run (bootstrap)
uv run procintel ingest pncp --incremental                        # later: watermark - overlap .. yesterday
uv run procintel bronze pncp --run-id <run-id>                    # Raw -> Bronze (deterministic, repeatable)
uv run procintel quality check --run-id <run-id>                  # checksums, ZSTD, schema, counts, provenance
```

Options for `ingest pncp`: `--run-id` (resume or name a run), `--limit N` (stop after N
procurements), `--modalidade CODE` (repeatable; must be active in the PNCP domain table),
`--max-requests N` (safety budget; the run fails instead of exceeding it).

- **Discovery:** `GET /api/consulta/v1/contratacoes/publicacao` requires one modalidade
  per call, so the active modalidades are read from the official domain table and
  discovery runs per modalidade and publication day.
- **Enrichment:** each procurement's items (paged), item results (only for items with
  `temResultado`), and contracts/empenhos. The listing already carries every procurement
  field used, so the detail endpoint is not called.
- **Reliability:** timeouts, retries only for network errors, timeouts, 408, 429 and 5xx,
  exponential backoff with jitter, `Retry-After`, bounded concurrency and pacing. Any other
  status an endpoint does not expect (e.g. a 4xx on items, results or contracts) is not
  retried: it fails the run, so an incomplete window is never reported as covered. The
  rejected response is kept in Raw under `errors/`. Runs can be resumed with the same
  `--run-id`: accepted responses are reused, never fetched twice, and rejected ones are
  asked again. The only non-2xx treated as data is PNCP's documented-by-behaviour
  `404` on the first contracts page ("no contracts").
- **Watermark:** the last publication date fully captured by a successful incremental run
  with full scope. Range, limited, sample and failed runs never move it. See
  [ADR 0005](docs/adr/0005-file-based-ingestion-state.md) for the exact semantics and limits.
  For Compras.gov.br, it moves only up to the newest publication day with records (see below).

Settings come from environment variables with conservative defaults. **None of them is an
official PNCP limit; PNCP documents no rate limit.**

| Variable | Default | Meaning |
|---|---|---|
| `DATA_ROOT` | `data` | root of `raw/`, `bronze/`, `quarantine/`, `manifests/` (git-ignored) |
| `HTTP_MAX_CONCURRENCY` | `2` | concurrent requests |
| `HTTP_MIN_INTERVAL_SECONDS` | `0.5` | minimum spacing between request starts (≤ 2 req/s) |
| `HTTP_MAX_ATTEMPTS` | `5` | attempts per request, retryable failures only |
| `HTTP_CONNECT_TIMEOUT_SECONDS` / `HTTP_READ_TIMEOUT_SECONDS` / `HTTP_TOTAL_TIMEOUT_SECONDS` | `10` / `60` / `120` | per attempt |
| `PNCP_WINDOW_DAYS` | `1` | publication days per discovery call |
| `PNCP_OVERLAP_DAYS` | `2` | days re-read before the watermark in incremental runs |
| `COMPRASGOV_PAGE_SIZE` / `COMPRASGOV_CATALOG_PAGE_SIZE` | `500` | page size (official range 10..500) |
| `COMPRASGOV_WINDOW_DAYS` / `COMPRASGOV_LEGACY_WINDOW_DAYS` | `1` / `7` | publication days per listing call |
| `COMPRASGOV_OVERLAP_DAYS` | `2` | days re-read before the Compras.gov.br watermark |
| `COMPRASGOV_PUBLICATION_LAG_DAYS` | `8` | default incremental end = today − lag (delay observed on 2026-09-22; a query horizon, not proof of completeness) |

Data layout under `DATA_ROOT` (never committed):

```
raw/source=pncp/run_id=<run>/endpoint=<family>/<request-sha256>.json (+ .meta.json)
raw/source=pncp/run_id=<run>/errors/endpoint=<family>/<request-sha256>.<n>.json (+ .meta.json)   # rejected answers
bronze/source=pncp/entity=<procurements|procurement_items|item_results|contracts>/publication_month=YYYY-MM/part-<run>.parquet
quarantine/source=pncp/run_id=<run>/quarantine.parquet
manifests/source=pncp/{runs/<run>.json, checkpoints/<run>.json, watermark.json}
raw/source=comprasgov/run_id=<run>/endpoint=<family>/…  |  raw/source=comprasgov/run_id=<run>/file=<dataset>/<file>.csv (+ .meta.json)
bronze/source=comprasgov/entity=<modern_procurements|modern_items|modern_results|legacy_procurements|legacy_items|catalog_material_items|catalog_service_items>/part-<run>.parquet
manifests/source=comprasgov/{runs/, checkpoints/, watermark.json}      # watermark: Lei 14.133 API stream only
silver/run_id=<id>/entity=<entity>/                                    # promoted Silver (Spark Parquet/ZSTD)
silver/_rejected/run_id=<id>/                                          # a run whose gates failed
quality/silver/run_id=<id>/{report.json, diagnostics/}
manifests/silver/runs/<id>.json
tmp/spark/<id>/                                                        # Spark scratch, removed after each run
```

## Compras.gov.br ingestion

```bash
uv run procintel ingest compras --from 2026-09-10 --to 2026-09-10          # Lei 14.133 range
uv run procintel ingest compras --incremental --from 2026-09-01             # first incremental run
uv run procintel ingest compras --incremental                               # watermark - overlap .. today - lag
uv run procintel ingest compras-legacy --from 2023-12-04 --to 2023-12-04    # bounded legacy slice
uv run procintel ingest compras-catalog --kind service                      # full CATSER snapshot
uv run procintel ingest compras-catalog --kind material --code 454460       # partial CATMAT snapshot
uv run procintel import compras-csv --dataset itens --file <downloaded official CSV> \
    --source-url https://repositorio.dados.gov.br/seges/comprasgov/diario/<file>.csv
uv run procintel bronze compras --run-id <run-id>
uv run procintel quality check --source comprasgov --run-id <run-id>
```

- **Lei 14.133 (API):** discovery by Compras.gov.br modalidade (the 13 codes of Manual v2.0
  §10.1) x publication day; items and results through the `_Id` endpoints of each
  `idCompra` (no global scans). Only this stream has a watermark. The incremental end stays
  `COMPRASGOV_PUBLICATION_LAG_DAYS` (8) behind today because the source publishes with a
  delay (observed, not official). That delay is not trusted as complete: the watermark moves
  only up to the newest publication day with records. Days at the end of the window that
  are empty in every modalidade stay queried but unconfirmed, and the next run reads them
  again (see `DATA_SOURCES.md`).
- **Legacy:** `1_consultarLicitacao` with `pertence14133=false` and the items of each
  licitação; range only.
- **Catalogues:** versioned snapshots, never part of a procurement run.
- **CSV:** one official file already downloaded (never crawled or downloaded by the CLI),
  copied into Raw with its SHA-256 and mapped column by column onto the API fields.

## CNPJ registry (Receita Federal)

```bash
uv run procintel ingest cnpj                                   # latest release; or --release 2026-11
uv run procintel bronze cnpj --release 2026-11                 # scope = every eligible procurement run
uv run procintel silver build --all-eligible --cnpj-scan <scan-id>
```

- **Raw:** the official zips of one release (about 7.2 GB for the files used), with size,
  SHA-256, ETag and zip member recorded; downloads resume with `Range` while the ETag holds.
  Shareholder files are never downloaded.
- **Bronze:** each zip streamed through Arrow's CSV reader (ISO-8859-1, quoted fields), kept
  only for the CNPJs the procurement runs reference (plus their head offices) and the domain
  tables; address and contact columns dropped; malformed lines quarantined and counted; the
  scan records its scope digest and coverage.
- **Silver:** `company` (`cnpj_root:<8>`) and `establishment` (`cnpj:<14>`, the supplier key),
  typed and labelled from the release's own domain tables.

## Gold and publication

```bash
uv run procintel gold build --silver-run <silver-run-id>     # dbt build: models + data tests
make dev-db                                                   # dev PostgreSQL on 127.0.0.1:15432
make publish-dev GOLD_RUN_ID=<gold-run-id>                    # atomic swap of the serving schema
```

| Mart | Grain |
|---|---|
| `fct_procurement` | procurement, with buyer, counts, totals, signal count, official portal link |
| `fct_procurement_item`, `fct_award`, `fct_contract` | item, award result, contract |
| `dim_buyer`, `dim_supplier` | buying unit; legal-person supplier with CNPJ register facts |
| `price_reference`, `award_price_position` | comparable group (same code or description **and** unit); award vs its group |
| `signal` | review signal: rule, severity, evidence, templated explanation ([methodology](docs/methodology.md)) |
| `agg_monthly`, `search_document`, `source_provenance` | month × UF × modality; searchable text; source records |

Signals are statistical patterns for human review, **not evidence of fraud**. Publication
creates `serving_next_<n>`, loads every mart with `COPY`, adds keys and indexes (Portuguese
accent-insensitive full text on `search_document`), checks row counts against the Gold
manifest and swaps schemas in one transaction; a failure leaves the live schema untouched and
is recorded in `ops.publication`.

## Silver (canonical, local Spark)

```bash
uv run procintel silver build --all-eligible                      # or --input pncp:<run> --input comprasgov:<run>
uv run procintel silver quality --run-id <silver-run-id>
```

- Entities: `procurement`, `procurement_item`, `award_result`, `contract` (PNCP only),
  `supplier` (legal persons only), `buyer`, `catalog_item`, `company` and `establishment`
  (CNPJ registry, when a scan is given), and `source_provenance`.
- Merge only by reliable keys (PNCP control number, PNCP item number, result sequence);
  PNCP wins shared fields, Compras.gov.br fills PNCP nulls, disagreements are counted; no
  fuzzy matching ([ADR 0007](docs/adr/0007-cross-source-identity-and-provenance.md)).
- Inputs must be succeeded, quality-checked, full-scope, non-sample runs. A catalogue
  snapshot of an explicit code list is allowed (missing codes then stay warnings); a
  page-capped snapshot, such as the live smoke's, is not.
- Written to a staging area, checked by the quality gates, then promoted to
  `silver/run_id=<id>/` or kept in `silver/_rejected/`; a report is always written.

## Local ports

| Port | Bound to | Service |
|---|---|---|
| 18080 (`GATEWAY_PORT`) | 127.0.0.1 only | Caddy gateway |

Nothing else is published on the host. The ingestion CLI opens no port; local Spark binds
only to 127.0.0.1 with its UI disabled, and only while a Silver job runs.

## API endpoints

| Method | Path | Purpose |
|---|---|---|
| GET | `/api/v1/health/live` | process is alive |
| GET | `/api/v1/health/ready` | PostgreSQL is reachable (`503` otherwise) |
| GET | `/api/v1/meta/version` | application name, version and environment |

OpenAPI: `/api/v1/openapi.json`, interactive docs at `/api/v1/docs`.
There are no write, ingestion or admin endpoints.

## Repository layout

```
apps/api/                         FastAPI application (package `app`) and its tests
apps/web/                         Next.js application
src/procurement_intel/            shared library and `procintel` CLI
  ingestion/                      engine, HTTP client, Raw, contracts, Bronze helpers, run state
  ingestion/pncp/                 PNCP contracts, endpoints, pipeline, Bronze, quality, sample
  ingestion/comprasgov/           Compras.gov.br contracts, endpoints, pipeline, CSV import, Bronze
  ingestion/cnpj/                 CNPJ share client (WebDAV), release download, scoped scan
  silver/                         Silver schemas, inputs, transforms, registry, gates, build (Spark)
  gold/                           Gold build: dbt invocation, gates, promotion
  serving/                        publication into PostgreSQL, Alembic migrations (ops schema)
transform/gold/                   dbt project (DuckDB): staging, intermediate, marts, data tests
spark/jobs/                       thin batch entrypoints (Silver build and quality)
tests/unit, tests/contract        offline tests; tests/fixtures = synthetic PNCP/Compras/CNPJ data
tests/silver                      Silver tests on a shared local Spark session
infra/, scripts/                  Dockerfiles, gateway config, smoke and DB checks
docs/architecture/, docs/adr/     architecture notes and decision records
.github/workflows/                CI
```

## Not implemented yet

The CNPJ shareholder files (QSA, never downloaded by design), embeddings, semantic search,
the API endpoints and web UI over the published data, any scheduler, and public deployment. Not ingested: PNCP annual
plans (PCA), price-registration intentions (IRP), atas and documents; Compras.gov.br ARP,
Pesquisa de Preços, Contratos (module 09), Pregões/Compras sem Licitação/RDC, SICAF, and a
full national history. None of this should be read as provided.

## Data, provenance and licensing

Only public data is used. Every Bronze row carries its provenance: run, request
fingerprint (API) or file line (CSV), Raw file and checksum, fetch or import time, source
timestamps and a record hash; every Silver entity has one `source_provenance` row per source
record. Invalid records are quarantined and counted, never dropped silently. Source facts are
never replaced with generated content. See [DATA_SOURCES.md](DATA_SOURCES.md),
[DATA_LICENSES.md](DATA_LICENSES.md) (PNCP: no explicit dataset licence found;
Compras.gov.br: official reuse statement, catalogue licence "Creative Commons Attribution"
without version) and [ATTRIBUTION.md](ATTRIBUTION.md).

Both sources can include natural-person suppliers (CPF and names). They stay in the local
Raw and Bronze layers only; Silver keeps just the supplier type for them and has no person
dimension. Nothing is exposed through the API or web app, and there is no person search or
enrichment.

**Code license: pending the owner's decision** (Apache-2.0 has been proposed). No
license file is published, so no rights are granted beyond viewing this private repository.

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).
