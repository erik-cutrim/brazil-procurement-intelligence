# Architecture overview (Stage 1)

This describes what is implemented now. Later stages extend it through ADRs.

## Shape

One repository, one deployable stack, separated into modules rather than services
([ADR 0001](../adr/0001-modular-monolith.md)):

| Path | Module | Language |
|---|---|---|
| `src/procurement_intel` | shared library (today: JSON logging) | Python 3.13 |
| `apps/api` | HTTP API, package `app`, depends on `procurement_intel` | Python 3.13 / FastAPI |
| `apps/web` | web application | TypeScript / Next.js |

The Python side is a single uv workspace: the root project `procurement-intel` and the
member `apps/api` (`procurement-intel-api`) share one `uv.lock`. The API image installs
only `procurement-intel-api` and its dependencies (no dev tools).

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
