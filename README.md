# Brazil Procurement Intelligence

Brazil Procurement Intelligence aims to turn Brazilian public procurement open
data into a searchable, analysable and traceable dataset, where every served
fact can be traced back to its official source.

## Status: Stage 1 — repository foundation

What exists today is the foundation only: toolchains, a minimal API and web
app, PostgreSQL with pgvector, a local gateway, quality gates and CI.
**No procurement data is ingested, stored or served yet.**

## Architecture (Stage 1)

A modular monolith in one repository ([ADR 0001](docs/adr/0001-modular-monolith.md)):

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

- **api**: FastAPI, Python 3.13, `/api/v1` health and version endpoints.
- **web**: Next.js (App Router, TypeScript strict), a single placeholder page.
- **postgres**: PostgreSQL 18 with the `vector` extension enabled ([ADR 0002](docs/adr/0002-postgresql-serving-datastore.md), [ADR 0003](docs/adr/0003-pgvector-in-postgresql.md)).
- **caddy**: the stack's gateway, HTTP only, published on loopback. Public TLS
  is handled by the VPS-level Caddy and is out of scope for Stage 1
  ([ADR 0004](docs/adr/0004-caddy-gateway-on-shared-vps.md)).

More detail: [docs/architecture/overview.md](docs/architecture/overview.md).

## Prerequisites

| Tool | Version | Notes |
|---|---|---|
| Docker Engine + Compose plugin | Compose v2+ | runs the stack |
| uv | 0.12.17 | enforced by `required-version` in `pyproject.toml` |
| Python | 3.13.15 | installed and managed by uv (`.python-version`); the system Python is not used |
| Node.js + npm | 22.22.x (`.nvmrc`) | web app tooling |
| GNU Make, curl, openssl | any recent | used by the Makefile and scripts |

Install uv from its official installer, pinned to the release:
`curl -LsSf https://astral.sh/uv/0.12.17/install.sh | sh`

## Quick start

```bash
make bootstrap   # uv sync --locked, npm ci, create .env with a random DB password
make serve       # build and start the stack; waits until every service is healthy
make smoke       # web, API liveness and API readiness through the gateway
```

Then open <http://127.0.0.1:18080>.

Other targets (`make help` lists them all):

| Target | What it does |
|---|---|
| `make lint` | Ruff lint + format check, mypy (strict), ESLint, TypeScript check |
| `make test` | pytest (unit tests; no database required) |
| `make web-build` | Next.js production build |
| `make db-check` | PostgreSQL version, pgvector version and a vector query, inside the container |
| `make ps` / `make logs` | container status / recent logs |
| `make stop` | stop and remove this project's containers; **the database volume is kept** |

To also delete the local database: `docker compose down --volumes` (irreversible).

## Local ports

| Port | Bound to | Service |
|---|---|---|
| 18080 (`GATEWAY_PORT`) | 127.0.0.1 only | Caddy gateway |

Nothing else is published on the host. The API (8000), web (3000) and
PostgreSQL (5432) are reachable only on the compose networks, and PostgreSQL's
network has no outbound access.

## API endpoints

| Method | Path | Purpose |
|---|---|---|
| GET | `/api/v1/health/live` | process is alive |
| GET | `/api/v1/health/ready` | PostgreSQL is reachable (`503` otherwise) |
| GET | `/api/v1/meta/version` | application name, version and environment |

OpenAPI: `/api/v1/openapi.json`, interactive docs at `/api/v1/docs`.
There are no write or admin endpoints.

## Repository layout

```
apps/api/            FastAPI application (package `app`) and its tests
apps/web/            Next.js application
src/procurement_intel/  shared Python library (structured logging for now)
tests/               tests for the shared library
infra/docker/        Dockerfiles and PostgreSQL init scripts
infra/caddy/         gateway configuration
scripts/             smoke and database checks used by make and CI
docs/architecture/   architecture notes
docs/adr/            architecture decision records
.github/workflows/   CI
```

## Not implemented yet

Data ingestion (PNCP, Compras.gov.br, CNPJ or any other source), Spark jobs,
dbt models, database schema and migrations, embeddings, semantic search,
anomaly detection, the real web UI, and any public deployment. These belong to
later stages and nothing in this repository should be read as providing them.

## Data, provenance and licensing

The project will only use public data, keep provenance for every record and
never replace source facts with generated content. Source-by-source status is
tracked in [DATA_SOURCES.md](DATA_SOURCES.md) and [DATA_LICENSES.md](DATA_LICENSES.md);
third-party software is listed in [ATTRIBUTION.md](ATTRIBUTION.md).

**License: pending the owner's decision** (Apache-2.0 has been proposed). No
license file is published yet, so no rights are granted beyond viewing this
private repository.

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).
