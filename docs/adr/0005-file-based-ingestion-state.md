# ADR 0005: File-based Raw/Bronze and run state for Stage 2 ingestion

- Status: accepted
- Date: 2026-09-22

## Context

Stage 2 ingests PNCP as a local batch job. The serving schema and its migrations (and
therefore an `ops` schema in PostgreSQL) belong to Stage 5. The ingestion still needs
forensic storage of what the source returned, a typed layer for later stages, and
persistent run state: manifests, resume checkpoints and a watermark.

## Decision

- **Raw:** every response is stored as received, one body file plus one metadata file per
  request, under `DATA_ROOT/raw/source=pncp/run_id=<run>/endpoint=<family>/`. Writes are
  atomic (temporary file + rename), and the metadata file is the commit marker. Within a
  run, a request (identified by the SHA-256 of method, URL and sorted query) is stored once,
  and repeated reads are served from disk. This is what makes resume and re-runs safe.
  Answers an endpoint does not accept (anything but 200/204, plus the 404 of a first contracts
  page) are kept as evidence under `errors/`. They are append-only and never reused, and they
  fail the run, so a window with missing children can never move the watermark. A resume asks
  again. The plan fingerprint covers every persisted run parameter, `max_requests` included,
  so a run id cannot be resumed with other parameters.
- **Bronze:** Parquet with ZSTD compression, written with pyarrow only (no pandas or Polars).
  It is rebuilt deterministically from a run's Raw, keeps PNCP field names and carries
  provenance columns. It is partitioned by entity and publication month, with one file per
  run. There is no cross-source merge.
- **Run state:** small versioned JSON files under `DATA_ROOT/manifests/source=pncp/`: run
  manifests, checkpoints and `watermark.json`. They map to future `ops.pipeline_run` and
  `ops.source_watermark` tables. No Alembic and no ops schema in this stage.
- **HTTP:** one shared async client built on `httpx2`, which was already locked for the test
  client. The retry, backoff, `Retry-After`, concurrency and pacing policy is written in
  the project, with no extra retry library.
- **Watermark semantics:** `watermark.json` holds the last publication date whose discovery
  and enrichment were completely captured into Raw by a **succeeded, full-scope,
  incremental** run. It only moves forward and is re-checked for concurrent changes.
  Range (backfill) runs, `--limit` or `--modalidade` runs, sample runs and failed runs never
  move it.
  - An incremental run reads from `watermark + 1 − PNCP_OVERLAP_DAYS` to yesterday
    (Brasília).
  - The first incremental run needs an explicit `--from`, so there is no implicit national
    backfill.
  - Overlapping reads are resolved downstream by natural key and record hash.

## Consequences

- Stages 3+ read Bronze Parquet; Raw lets any Bronze file be rebuilt and audited.
- Only runs with `status = succeeded` and `scope = full` may be consumed downstream. Limited
  runs write Bronze only for the procurements they processed and count the rest as
  `rows_out_of_scope`.
- Publication-window discovery cannot see updates to procurements published before the
  overlap window. PNCP's `/v1/contratacoes/atualizacao` (global update date) exists and
  could drive a separate update watermark later; that needs its own decision.
- A single writer per DATA_ROOT is assumed. The watermark conflict check detects, but does
  not prevent, concurrent runs.
- Moving run state into PostgreSQL in Stage 5 means copying these fields; the file formats
  carry `format_version: 1`.
