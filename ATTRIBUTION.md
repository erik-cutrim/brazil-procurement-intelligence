# Attribution

Third-party software used directly by the project (Stages 1–3). Exact versions are in `uv.lock`,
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
| [Pydantic](https://docs.pydantic.dev/) / pydantic-settings | validation, settings, source contracts | MIT |
| [httpx2](https://github.com/pydantic/httpx2) | HTTP client for ingestion (and the API test client) | BSD-3-Clause |
| [Apache Arrow / pyarrow](https://arrow.apache.org/) | Bronze Parquet (ZSTD) | Apache-2.0 |
| [Apache Spark / PySpark](https://spark.apache.org/) 4.0.4 | Silver batch transformations (local mode) | Apache-2.0 |
| [Py4J](https://www.py4j.org/) | PySpark's bridge to the JVM | BSD-3-Clause |
| OpenJDK 17 (host package; Eclipse Temurin 17 in CI) | JVM for Spark | GPL-2.0 with Classpath Exception |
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
| [TypeScript](https://www.typescriptlang.org/) | Apache-2.0 |
| [ESLint](https://eslint.org/) / eslint-config-next | MIT |

## Data

- Procurement data from the **Portal Nacional de Contratações Públicas (PNCP)**,
  <https://pncp.gov.br>.
- Procurement, legacy (federal) and CATMAT/CATSER catalogue data from **Compras.gov.br —
  dados abertos**, Ministério da Gestão e da Inovação em Serviços Públicos (MGI/Seges),
  <https://dadosabertos.compras.gov.br> and <https://repositorio.dados.gov.br/seges/comprasgov/>.

- Company register data from the **Cadastro Nacional da Pessoa Jurídica (CNPJ) — dados
  abertos**, Receita Federal do Brasil, <https://arquivos.receitafederal.gov.br> (public share
  "Dados/Cadastros/CNPJ").

Licensing status is tracked in [DATA_LICENSES.md](DATA_LICENSES.md).
