# Brazil Procurement Intelligence

Brazil Procurement Intelligence aims to turn Brazilian public procurement open
data into a searchable, analysable and traceable dataset, where every served
fact can be traced back to its official source.

## Status: Stage 2 — source contracts + PNCP ingestion

- **Stage 1 (done):** toolchains, a minimal API and web app, PostgreSQL with
  pgvector, a local gateway, quality gates and CI.
- **Stage 2 (this stage):** a batch CLI (`procintel`) that reads the official PNCP
  API into a local, file-based **Raw** layer and a typed **Bronze** layer
  (Parquet/ZSTD), with executable source contracts, quarantine, run manifests,
  checkpoints and a watermark.

Nothing is loaded into PostgreSQL yet, and the API and web app do not serve any
procurement data.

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

Batch ingestion (Stage 2, local CLI, [ADR 0005](docs/adr/0005-file-based-ingestion-state.md)):

```
PNCP official API ──GET──► shared HTTP client ──► Raw (as received) ──► contracts ──► Bronze (Parquet/ZSTD)
 (public, no auth)         retries, pacing        + forensic meta         │               + quarantine
                                                                          └──► run manifest, checkpoint, watermark
```

- **api**: FastAPI, Python 3.13, `/api/v1` health and version endpoints.
- **web**: Next.js (App Router, TypeScript strict), a single placeholder page.
- **postgres**: PostgreSQL 18 with the `vector` extension enabled ([ADR 0002](docs/adr/0002-postgresql-serving-datastore.md), [ADR 0003](docs/adr/0003-pgvector-in-postgresql.md)).
- **caddy**: the stack's gateway, HTTP only, published on loopback. Public TLS
  is handled by the VPS-level Caddy ([ADR 0004](docs/adr/0004-caddy-gateway-on-shared-vps.md)).
- **procintel**: batch CLI, run on the host through uv. It is not a network service.

More detail: [docs/architecture/overview.md](docs/architecture/overview.md).

## Prerequisites

| Tool | Version | Notes |
|---|---|---|
| Docker Engine + Compose plugin | Compose v2+ | runs the serving stack |
| uv | 0.12.17 | enforced by `required-version` in `pyproject.toml` |
| Python | 3.13.15 | installed and managed by uv (`.python-version`); the system Python is not used |
| Node.js + npm | 22.22.x (`.nvmrc`) | web app tooling |
| GNU Make, curl, openssl | any recent | used by the Makefile and scripts |

Install uv from its official installer, pinned to the release:
`curl -LsSf https://astral.sh/uv/0.12.17/install.sh | sh`

## Quick start

```bash
make bootstrap         # uv sync --locked (incl. ingestion extra), npm ci, .env with a random DB password
make serve             # build and start the stack; waits until every service is healthy
make smoke             # web, API liveness and API readiness through the gateway
make pipeline-sample   # offline PNCP pipeline from fixtures: Raw -> Bronze -> quality checks
```

Then open <http://127.0.0.1:18080>.

| Target | What it does |
|---|---|
| `make lint` | Ruff lint + format check, mypy (strict), ESLint, TypeScript check |
| `make test` | pytest: unit and contract tests (offline, no database, no network) |
| `make pipeline-sample` | deterministic offline sample of the full PNCP pipeline (writes to `data/sample/`) |
| `make ingest-pncp` | incremental PNCP ingestion + Bronze + checks; first run needs `FROM=YYYY-MM-DD` |
| `make source-smoke-pncp` | tiny **live** PNCP check (1 day, 1 modalidade, 3 procurements, ≤150 requests) |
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

Data layout under `DATA_ROOT` (never committed):

```
raw/source=pncp/run_id=<run>/endpoint=<family>/<request-sha256>.json (+ .meta.json)
raw/source=pncp/run_id=<run>/errors/endpoint=<family>/<request-sha256>.<n>.json (+ .meta.json)   # rejected answers
bronze/source=pncp/entity=<procurements|procurement_items|item_results|contracts>/publication_month=YYYY-MM/part-<run>.parquet
quarantine/source=pncp/run_id=<run>/quarantine.parquet
manifests/source=pncp/{runs/<run>.json, checkpoints/<run>.json, watermark.json}
```

## Local ports

| Port | Bound to | Service |
|---|---|---|
| 18080 (`GATEWAY_PORT`) | 127.0.0.1 only | Caddy gateway |

Nothing else is published on the host. The ingestion CLI opens no port.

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
  ingestion/                      HTTP client, Raw, run manifest, checkpoint/watermark
  ingestion/pncp/                 PNCP contracts, endpoints, pipeline, Bronze, quality, sample
tests/unit, tests/contract        offline tests; tests/fixtures/pncp = synthetic PNCP responses
infra/, scripts/                  Dockerfiles, gateway config, smoke and DB checks
docs/architecture/, docs/adr/     architecture notes and decision records
.github/workflows/                CI
```

## Not implemented yet

Compras.gov.br and CNPJ sources, Silver/cross-source models, Spark, dbt, Gold, loading
into PostgreSQL, embeddings, semantic search, anomaly detection, the real web UI, any
scheduler, and public deployment. PNCP annual plans (PCA), price-registration intentions
(IRP), atas and documents are not ingested. None of this should be read as provided.

## Data, provenance and licensing

Only public data is used. Every Bronze row carries its provenance: run, request
fingerprint, Raw file and checksum, fetch time, source timestamps and a record hash.
Invalid records are quarantined and counted, never dropped silently. Source facts are
never replaced with generated content. See [DATA_SOURCES.md](DATA_SOURCES.md),
[DATA_LICENSES.md](DATA_LICENSES.md) (no explicit dataset licence has been found for
PNCP) and [ATTRIBUTION.md](ATTRIBUTION.md).

PNCP responses can include natural-person suppliers (CPF and names). They stay in the
local Raw and Bronze layers only. Nothing is exposed through the API or web app, and
there is no person search or enrichment.

**Code license: pending the owner's decision** (Apache-2.0 has been proposed). No
license file is published, so no rights are granted beyond viewing this private repository.

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).
