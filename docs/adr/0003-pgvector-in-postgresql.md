# ADR 0003: pgvector inside the same PostgreSQL

- Status: accepted
- Date: 2026-09-22

## Context

Later stages plan semantic search over procurement text. Vector search could live in a
dedicated vector database or in PostgreSQL next to the records it describes.

## Decision

Use the pgvector extension (0.8.6) in the same PostgreSQL instance, via the maintained
`pgvector/pgvector` image (`0.8.6-pg18-trixie`, pinned by digest). The `vector` extension
is created when the database is first initialised. No separate vector database.

## Consequences

- Vectors can be joined and filtered with the source records and their provenance in one
  query and one transaction.
- One backup and one access-control model cover both.
- Index choice (e.g. HNSW vs. IVFFlat vs. exact search) is deferred until there is data to
  benchmark; no index is created in Stage 1.
- Upgrading PostgreSQL or pgvector means changing one image reference.
