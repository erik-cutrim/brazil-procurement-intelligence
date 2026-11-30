# Contributing

## Setup

Follow the README's prerequisites, then `make bootstrap`.

## Before opening a pull request

```bash
make lint       # Ruff, mypy (strict), ESLint, TypeScript
make test       # pytest (unit, contract and Silver on local Spark; offline)
make pipeline-sample   # offline pipeline: PNCP + Compras.gov.br -> Bronze -> Silver, deterministic
make spark-check       # local Spark (needs Java 17/21) starts without UI
make web-build  # Next.js production build
make serve && make smoke && make db-check   # end-to-end, through the gateway
```

CI (`.github/workflows/ci.yml`) runs the same checks on every pull request and on `main`.

## Conventions

- **Python**: managed only by uv. Add dependencies with `uv add` (use
  `--package procurement-intel-api` for API-only dependencies) and commit `uv.lock`.
  Batch-only dependencies go in the root extras (`ingestion`, `silver`), never in the API.
  New releases younger than 7 days are not resolved (dependency cooldown in `pyproject.toml`).
- **JavaScript**: npm only; commit `apps/web/package-lock.json`.
- **Docker images**: pinned by tag and digest. Bump both deliberately.
- **Commits**: [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`, `docs:`, `chore:` ...).
- **Architecture**: follow the ADRs in `docs/adr/`. A deviation needs evidence and a new
  ADR (copy the Context / Decision / Consequences structure of an existing one).
- **Scope**: work stage by stage; do not add components for future stages early.
- **Data**: never commit datasets or secrets (`/data/` is git-ignored). `.env` is local only;
  `.env.example` holds names and safe defaults. Test fixtures must be synthetic: no real
  CPF or personal data.
- **Sources**: new sources or endpoints need an entry in `DATA_SOURCES.md` and
  `DATA_LICENSES.md`, executable contracts and fixtures. Live calls stay out of CI.
