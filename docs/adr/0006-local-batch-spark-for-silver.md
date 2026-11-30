# ADR 0006: Local batch Spark (PySpark 4.0.4) for the canonical Silver layer

- Status: accepted
- Date: 2026-09-22

## Context

Stage 3 integrates two sources (PNCP and Compras.gov.br, reached by API and by official CSV
files) into canonical entities. That work is joins, window functions, de-duplication and
gate computations over data that grows with national history. Raw and Bronze stay in plain
Python and pyarrow (ADR 0005): they are source-aligned and written record by record. Silver
is the first layer that reads many runs of several sources at once.

## Decision

- **Engine:** Apache Spark through **PySpark 4.0.4** (official PyPI release, 2026-07-15;
  Spark 4.0.x runs on Java 17/21 and Python 3.9+). It is installed only through the `silver`
  extra of the root package; the FastAPI image installs `procurement-intel-api`, which does
  not depend on it.
- **Local and batch only:** `local[2]` inside the Python process that runs the job
  (`procintel silver build`, `spark/jobs/silver_build.py`, `procintel pipeline sample`). No
  master, no workers, no Spark container, no long-running service.
- **Isolation on the shared VPS:** Spark UI disabled; the driver binds to 127.0.0.1;
  session time zone UTC; ZSTD Parquet; scratch space under `DATA_ROOT/tmp/spark/<run>`
  (removed after the run, never in the repository); workers use `sys.executable` (the uv
  environment). The JVM is the host's OpenJDK 17 (not replaced) and ends with the Python
  process. CI uses Temurin 17 through `actions/setup-java`.
- **Native functions only:** transformations use Spark SQL functions (hashing with `sha2`,
  window functions, `to_json`); no Python UDFs.
- **Why Spark starts at Silver:** Bronze is per-run and per-source, bounded by what one run
  fetched; Silver is the cross-run, cross-source join and is where the data volume and the
  join shapes justify a distributed-capable engine. Running Spark locally keeps one code
  path from the sample to larger backfills without new infrastructure.
- **Serving stays independent of Spark:** Silver is files on disk. Online requests never
  touch Spark; publishing to PostgreSQL is a later stage.
- **Determinism:** Spark output files are not byte-stable (names, part counts, metadata).
  Each Silver entity gets a logical digest instead: SHA-256 over the schema version, entity,
  schema and the sorted per-row hashes. Re-running on the same inputs must give the same
  canonical IDs, record hashes and digests (tested).

## Consequences

- A JDK 17+ is a prerequisite for Silver (not for ingestion or the API); `make spark-check`
  reports Spark, Java and Python versions and confirms that no UI is started.
- On the tiny sample, Spark's fixed per-job overhead dominates (a Silver build takes about
  half a minute). This is accepted for a batch layer; it is not a serving path.
- Going beyond one machine would need a new ADR (cluster, storage, scheduling). Nothing in
  Stage 3 prepares that.
