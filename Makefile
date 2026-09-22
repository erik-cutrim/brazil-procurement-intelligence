SHELL := /usr/bin/env bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

COMPOSE := docker compose
WEB := npm --prefix apps/web
export NEXT_TELEMETRY_DISABLED := 1

.PHONY: help bootstrap env lint format test web-build build serve stop ps logs smoke db-check

help: ## List available targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  %-10s %s\n", $$1, $$2}'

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
