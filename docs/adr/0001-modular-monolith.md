# ADR 0001: Monorepo and modular monolith

- Status: accepted
- Date: 2026-09-22

## Context

The project needs a data pipeline, an HTTP API and a web application, maintained by a very
small team on a single VPS. Operating several independently deployed services would add
network contracts, deployment and observability work without a scaling need to justify it.

## Decision

Keep everything in one repository and ship one stack. Code is separated by module, not by
service: `src/procurement_intel` (shared Python library), `apps/api` (FastAPI) and
`apps/web` (Next.js). The Python modules form one uv workspace with a single lockfile.
Microservices are out of scope.

## Consequences

- One CI pipeline and one compose file cover the whole system.
- Module boundaries are enforced by package structure and review, not by the network;
  the API depends on `procurement_intel`, never the reverse.
- The API image can still install only what it needs (`uv sync --package procurement-intel-api`).
- Splitting a module into a service later requires evidence and a new ADR.
