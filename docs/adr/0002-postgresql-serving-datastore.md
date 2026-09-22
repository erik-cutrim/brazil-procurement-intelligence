# ADR 0002: PostgreSQL as the serving datastore

- Status: accepted
- Date: 2026-09-22

## Context

The API will serve structured procurement records with filters, joins and aggregations,
and must keep provenance attached to each record. The data is relational and the project
does not need a second storage engine to serve it.

## Decision

Use PostgreSQL (major version 18) as the single serving database, run as a container in
the project's compose stack. It is reachable only on an internal compose network and is
never published on the host. No NoSQL store, Redis, Elasticsearch/OpenSearch or other
serving database is added.

## Consequences

- One engine to operate, back up and secure.
- Offline processing (later stages) writes finished, validated runs into PostgreSQL;
  online requests read only from PostgreSQL.
- Schema and migrations are introduced with the first real data (not in Stage 1).
- The host does not need a PostgreSQL server or client; checks use `psql` inside the
  container (`make db-check`).
