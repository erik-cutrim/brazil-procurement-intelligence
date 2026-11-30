SHELL := /usr/bin/env bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

COMPOSE := docker compose
WEB := npm --prefix apps/web
export NEXT_TELEMETRY_DISABLED := 1
PROCINTEL := uv run --locked procintel

# Evaluated once per make invocation (":=" keeps the value stable across recipe lines).
STAMP := $(shell date -u +%Y%m%dT%H%M%SZ)-$(shell od -An -N3 -tx1 /dev/urandom | tr -d ' \n')
RUN_ID := $(or $(RUN_ID),pncp-$(STAMP))
COMPRAS_RUN_ID := $(or $(COMPRAS_RUN_ID),comprasgov-$(STAMP))
SILVER_RUN_ID := $(or $(SILVER_RUN_ID),silver-$(STAMP))
GOLD_RUN_ID := $(or $(GOLD_RUN_ID),gold-$(STAMP))
# Development PostgreSQL (docker-compose.dev.yml): reachable from the host on loopback only.
DEV_COMPOSE := $(COMPOSE) -p bpi-dev -f docker-compose.yml -f docker-compose.dev.yml
POSTGRES_DEV_PORT ?= 15432
# Live smoke: one day (yesterday in Brasília), one modalidade, a handful of procurements.
SMOKE_DATE ?= $(shell TZ=America/Sao_Paulo date -d yesterday +%F)
SMOKE_MODALIDADE ?= 8
SMOKE_LIMIT ?= 3
SMOKE_MAX_REQUESTS ?= 150
# Compras.gov.br serves publications with a delay (observed ~8 days on 2026-09-22).
SMOKE_COMPRAS_DATE ?= $(shell TZ=America/Sao_Paulo date -d '10 days ago' +%F)
SMOKE_COMPRAS_MODALIDADE ?= 6
SMOKE_COMPRAS_LEGACY_DATE ?= 2023-12-04
KIND ?= material

.PHONY: help bootstrap env lint format test web-build build serve stop ps logs smoke db-check \
	ingest-pncp pipeline-sample source-smoke-pncp ingest-compras ingest-compras-catalog \
	silver silver-quality source-smoke-compras spark-check ingest-cnpj gold dev-db publish-dev \
	test-serving refresh pipeline-image

help: ## List available targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  %-18s %s\n", $$1, $$2}'

bootstrap: env ## Install locked Python and web dependencies; create .env if missing
	@command -v uv >/dev/null || { echo "uv is not installed (see README > Prerequisites)" >&2; exit 1; }
	uv sync --locked
	$(WEB) ci --no-audit --no-fund

env: .env ## Create .env from .env.example with a random POSTGRES_PASSWORD (never overwrites)

.env:
	cp .env.example .env
	sed -i "s/^POSTGRES_PASSWORD=.*/POSTGRES_PASSWORD=$$(openssl rand -hex 24)/" .env
	chmod 600 .env
	@echo "Created .env with a generated POSTGRES_PASSWORD."

lint: ## Ruff lint + format check, mypy, ESLint and TypeScript check
	uv run --locked ruff check .
	uv run --locked ruff format --check .
	uv run --locked mypy
	$(WEB) run lint
	$(WEB) run typecheck

format: ## Apply Ruff formatting and autofixes
	uv run --locked ruff format .
	uv run --locked ruff check --fix .

test: ## Run the Python test suite
	uv run --locked pytest

web-build: ## Production build of the web app
	$(WEB) run build

build: env ## Build the compose images
	$(COMPOSE) build

serve: env ## Build and start the stack, waiting until every service is healthy
	$(COMPOSE) up --detach --build --wait
	@echo "Gateway: http://$$($(COMPOSE) port caddy 80)"

stop: ## Stop and remove this project's containers (keeps the postgres volume)
	$(COMPOSE) down

ps: ## Show this project's containers
	$(COMPOSE) ps

logs: ## Show recent logs from this project's containers
	$(COMPOSE) logs --tail=200

smoke: ## Check web, API liveness and API readiness through the Caddy gateway
	scripts/smoke.sh

db-check: ## Check PostgreSQL and pgvector versions inside the running postgres container
	scripts/db-check.sh

ingest-pncp: ## Incremental PNCP run: Raw, Bronze, checks (FROM=YYYY-MM-DD bootstraps the 1st run)
	@out="$$($(PROCINTEL) ingest pncp --incremental $(if $(FROM),--from $(FROM)) --run-id $(RUN_ID))"; \
	echo "$$out"; \
	if grep -q '"status": "up_to_date"' <<<"$$out"; then exit 0; fi; \
	$(PROCINTEL) bronze pncp --run-id $(RUN_ID); \
	$(PROCINTEL) quality check --run-id $(RUN_ID)

pipeline-sample: ## Offline, deterministic pipeline: PNCP + Compras.gov.br -> Bronze -> Spark Silver
	$(PROCINTEL) pipeline sample

ingest-compras: ## Incremental Compras.gov.br Lei 14.133 run: Raw, Bronze, checks (FROM= bootstraps)
	@out="$$($(PROCINTEL) ingest compras --incremental $(if $(FROM),--from $(FROM)) --run-id $(COMPRAS_RUN_ID))"; \
	echo "$$out"; \
	if grep -q '"status": "up_to_date"' <<<"$$out"; then exit 0; fi; \
	$(PROCINTEL) bronze compras --run-id $(COMPRAS_RUN_ID); \
	$(PROCINTEL) quality check --source comprasgov --run-id $(COMPRAS_RUN_ID)

ingest-compras-catalog: ## Full CATMAT (KIND=material) or CATSER (KIND=service) snapshot: Raw, Bronze, checks
	$(PROCINTEL) ingest compras-catalog --kind $(KIND) --run-id catalog-$(KIND)-$(STAMP)
	$(PROCINTEL) bronze compras --run-id catalog-$(KIND)-$(STAMP)
	$(PROCINTEL) quality check --source comprasgov --run-id catalog-$(KIND)-$(STAMP)

silver: ## Build a Silver run from every eligible Bronze run (+ CNPJ_SCAN=...; promoted only if all gates pass)
	uv run --locked python spark/jobs/silver_build.py --all-eligible --run-id $(SILVER_RUN_ID) \
		$(if $(CNPJ_SCAN),--cnpj-scan $(CNPJ_SCAN),)

silver-quality: ## Show the gates of a Silver run (SILVER_RUN_ID=...)
	uv run --locked python spark/jobs/silver_quality.py --run-id $(SILVER_RUN_ID)

ingest-cnpj: ## Download the latest CNPJ release (~7 GB) and scan it for referenced CNPJs (RELEASE=)
	$(PROCINTEL) ingest cnpj $(if $(RELEASE),--release $(RELEASE),)
	$(PROCINTEL) bronze cnpj --release $${RELEASE:-$$(ls data/manifests/source=cnpj/releases | sed 's/.json//' | sort | tail -1)}

gold: ## Build and test the Gold marts of a Silver run (SILVER_RUN_ID=...; promoted only if all pass)
	$(PROCINTEL) gold build --silver-run $(SILVER_RUN_ID) --run-id $(GOLD_RUN_ID)

dev-db: env ## Start the development PostgreSQL on 127.0.0.1:$(POSTGRES_DEV_PORT) (separate project)
	$(DEV_COMPOSE) up -d --wait postgres

publish-dev: ## Publish a Gold run (GOLD_RUN_ID=...) into the development PostgreSQL
	set -a; . ./.env; set +a; \
	DATABASE_HOST=127.0.0.1 DATABASE_PORT=$(POSTGRES_DEV_PORT) DATABASE_NAME=$$POSTGRES_DB \
	DATABASE_USER=$$POSTGRES_USER DATABASE_PASSWORD=$$POSTGRES_PASSWORD \
	$(PROCINTEL) publish --gold-run $(GOLD_RUN_ID)

test-serving: dev-db ## Run the PostgreSQL tests (publication, API queries) against the dev database
	set -a; . ./.env; set +a; \
	PROCINTEL_TEST_DATABASE_PORT=$(POSTGRES_DEV_PORT) PROCINTEL_TEST_DATABASE_PASSWORD=$$POSTGRES_PASSWORD \
	uv run --locked pytest tests/serving apps/api/tests

refresh: ## Daily batch on the host: ingest, Bronze, CNPJ scan, Silver, Gold, embed, publish (dev db)
	set -a; . ./.env; set +a; \
	DATABASE_HOST=127.0.0.1 DATABASE_PORT=$(POSTGRES_DEV_PORT) DATABASE_NAME=$$POSTGRES_DB \
	DATABASE_USER=$$POSTGRES_USER DATABASE_PASSWORD=$$POSTGRES_PASSWORD \
	$(PROCINTEL) refresh $(if $(FROM),--bootstrap-from $(FROM),)

pipeline-image: ## Build the batch pipeline image (Java, Spark, dbt, embeddings); see docs/deploy.md
	$(COMPOSE) --profile batch build pipeline

spark-check: ## Start local Spark once (local[2], no UI) and report Spark/Java/Python versions
	$(PROCINTEL) silver spark-check

source-smoke-pncp: ## Tiny live PNCP check; never moves the watermark; not part of CI
	$(PROCINTEL) ingest pncp --from $(SMOKE_DATE) --to $(SMOKE_DATE) \
		--modalidade $(SMOKE_MODALIDADE) --limit $(SMOKE_LIMIT) \
		--max-requests $(SMOKE_MAX_REQUESTS) --run-id smoke-$(RUN_ID)
	$(PROCINTEL) bronze pncp --run-id smoke-$(RUN_ID)
	$(PROCINTEL) quality check --run-id smoke-$(RUN_ID)

source-smoke-compras: ## Tiny live Compras.gov.br check (Lei 14.133, legacy, 1 catalogue page); not CI
	COMPRASGOV_PAGE_SIZE=10 $(PROCINTEL) ingest compras --from $(SMOKE_COMPRAS_DATE) \
		--to $(SMOKE_COMPRAS_DATE) --modalidade $(SMOKE_COMPRAS_MODALIDADE) --limit $(SMOKE_LIMIT) \
		--max-requests 20 --run-id smoke-modern-$(STAMP)
	$(PROCINTEL) bronze compras --run-id smoke-modern-$(STAMP)
	$(PROCINTEL) quality check --source comprasgov --run-id smoke-modern-$(STAMP)
	COMPRASGOV_PAGE_SIZE=10 $(PROCINTEL) ingest compras-legacy --from $(SMOKE_COMPRAS_LEGACY_DATE) \
		--to $(SMOKE_COMPRAS_LEGACY_DATE) --limit 2 --max-requests 10 --run-id smoke-legacy-$(STAMP)
	$(PROCINTEL) bronze compras --run-id smoke-legacy-$(STAMP)
	$(PROCINTEL) quality check --source comprasgov --run-id smoke-legacy-$(STAMP)
	COMPRASGOV_CATALOG_PAGE_SIZE=10 $(PROCINTEL) ingest compras-catalog --kind service \
		--max-pages 1 --max-requests 3 --run-id smoke-catalog-$(STAMP)
	$(PROCINTEL) bronze compras --run-id smoke-catalog-$(STAMP)
	$(PROCINTEL) quality check --source comprasgov --run-id smoke-catalog-$(STAMP)
