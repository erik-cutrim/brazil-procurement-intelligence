# Attribution

Third-party software used directly by Stage 1. Exact versions are in `uv.lock`,
`apps/web/package-lock.json` and the image references in `docker-compose.yml` and
`infra/docker/`. Transitive dependencies carry their own licences.

## Runtime

| Component | Used for | Licence |
|---|---|---|
| [PostgreSQL](https://www.postgresql.org/) 18 | serving database | PostgreSQL License |
| [pgvector](https://github.com/pgvector/pgvector) 0.8.6 | vector type and search in PostgreSQL | PostgreSQL License |
| [Caddy](https://caddyserver.com/) 2.11 | stack gateway | Apache-2.0 |
| [Python](https://www.python.org/) 3.13 | API runtime | PSF-2.0 |
| [FastAPI](https://fastapi.tiangolo.com/) | API framework | MIT |
| [Starlette](https://www.starlette.io/) | ASGI toolkit under FastAPI | BSD-3-Clause |
| [Uvicorn](https://www.uvicorn.org/) | ASGI server | BSD-3-Clause |
| [Pydantic](https://docs.pydantic.dev/) / pydantic-settings | validation and settings | MIT |
| [psycopg](https://www.psycopg.org/psycopg3/) 3 (incl. psycopg-binary) | PostgreSQL driver | LGPL-3.0-only |
| [Node.js](https://nodejs.org/) 22 | web runtime | MIT |
| [Next.js](https://nextjs.org/) | web framework | MIT |
| [React](https://react.dev/) / React DOM | UI library | MIT |

## Development and CI

| Component | Licence |
|---|---|
| [uv](https://github.com/astral-sh/uv) | MIT OR Apache-2.0 |
| [Ruff](https://github.com/astral-sh/ruff) | MIT |
| [mypy](https://mypy-lang.org/) | MIT |
| [pytest](https://pytest.org/) | MIT |
| [httpx2](https://github.com/pydantic/httpx2) | BSD-3-Clause |
| [TypeScript](https://www.typescriptlang.org/) | Apache-2.0 |
| [ESLint](https://eslint.org/) / eslint-config-next | MIT |

Data attribution requirements are tracked separately in [DATA_LICENSES.md](DATA_LICENSES.md).
