# Pipeline reference

Commands and behaviour of each batch stage. The design decisions are in `docs/adr/`;
the sources in `DATA_SOURCES.md`.

## PNCP ingestion

```bash
uv run procintel ingest pncp --from 2026-09-18 --to 2026-09-18   # explicit range (backfill-style)
uv run procintel ingest pncp --incremental --from 2026-09-01      # first incremental run (bootstrap)
uv run procintel ingest pncp --incremental                        # later: watermark - overlap .. yesterday
uv run procintel bronze pncp --run-id <run-id>                    # Raw -> Bronze (deterministic, repeatable)
uv run procintel quality check --run-id <run-id>                  # checksums, ZSTD, schema, counts, provenance
```

Options for `ingest pncp`: `--run-id` (resume or name a run), `--limit N` (stop after N
procurements), `--modalidade CODE` (repeatable; must be active in the PNCP domain table),
`--max-requests N` (safety budget; the run fails instead of exceeding it).

- **Discovery:** `GET /api/consulta/v1/contratacoes/publicacao` requires one modalidade
  per call, so the active modalidades are read from the official domain table and
  discovery runs per modalidade and publication day.
- **Enrichment:** each procurement's items (paged), item results (only for items with
  `temResultado`), and contracts/empenhos. The listing already carries every procurement
  field used, so the detail endpoint is not called.
- **Reliability:** timeouts, retries only for network errors, timeouts, 408, 429 and 5xx,
  exponential backoff with jitter, `Retry-After`, bounded concurrency and pacing. Any other
  status an endpoint does not expect (e.g. a 4xx on items, results or contracts) is not
  retried: it fails the run, so an incomplete window is never reported as covered. The
  rejected response is kept in Raw under `errors/`. Runs can be resumed with the same
  `--run-id`: accepted responses are reused, never fetched twice, and rejected ones are
  asked again. The only non-2xx treated as data is PNCP's documented-by-behaviour
  `404` on the first contracts page ("no contracts").
- **Watermark:** the last publication date fully captured by a successful incremental run
  with full scope. Range, limited, sample and failed runs never move it. See
  [ADR 0005](adr/0005-file-based-ingestion-state.md) for the exact semantics and limits.
  For Compras.gov.br, it moves only up to the newest publication day with records (see below).

Settings come from environment variables with conservative defaults. **None of them is an
official PNCP limit; PNCP documents no rate limit.**

| Variable | Default | Meaning |
|---|---|---|
| `DATA_ROOT` | `data` | root of `raw/`, `bronze/`, `quarantine/`, `manifests/` (git-ignored) |
| `HTTP_MAX_CONCURRENCY` | `2` | concurrent requests |
| `HTTP_MIN_INTERVAL_SECONDS` | `0.5` | minimum spacing between request starts (≤ 2 req/s) |
| `HTTP_MAX_ATTEMPTS` | `5` | attempts per request, retryable failures only |
| `HTTP_CONNECT_TIMEOUT_SECONDS` / `HTTP_READ_TIMEOUT_SECONDS` / `HTTP_TOTAL_TIMEOUT_SECONDS` | `10` / `60` / `120` | per attempt |
| `PNCP_WINDOW_DAYS` | `1` | publication days per discovery call |
| `PNCP_OVERLAP_DAYS` | `2` | days re-read before the watermark in incremental runs |
| `COMPRASGOV_PAGE_SIZE` / `COMPRASGOV_CATALOG_PAGE_SIZE` | `500` | page size (official range 10..500) |
| `COMPRASGOV_WINDOW_DAYS` / `COMPRASGOV_LEGACY_WINDOW_DAYS` | `1` / `7` | publication days per listing call |
| `COMPRASGOV_OVERLAP_DAYS` | `2` | days re-read before the Compras.gov.br watermark |
| `COMPRASGOV_PUBLICATION_LAG_DAYS` | `8` | default incremental end = today − lag (delay observed on 2026-09-22; a query horizon, not proof of completeness) |

Data layout under `DATA_ROOT` (never committed):

```
raw/source=pncp/run_id=<run>/endpoint=<family>/<request-sha256>.json (+ .meta.json)
raw/source=pncp/run_id=<run>/errors/endpoint=<family>/<request-sha256>.<n>.json (+ .meta.json)   # rejected answers
bronze/source=pncp/entity=<procurements|procurement_items|item_results|contracts>/publication_month=YYYY-MM/part-<run>.parquet
quarantine/source=pncp/run_id=<run>/quarantine.parquet
manifests/source=pncp/{runs/<run>.json, checkpoints/<run>.json, watermark.json}
raw/source=comprasgov/run_id=<run>/endpoint=<family>/…  |  raw/source=comprasgov/run_id=<run>/file=<dataset>/<file>.csv (+ .meta.json)
bronze/source=comprasgov/entity=<modern_procurements|modern_items|modern_results|legacy_procurements|legacy_items|catalog_material_items|catalog_service_items>/part-<run>.parquet
manifests/source=comprasgov/{runs/, checkpoints/, watermark.json}      # watermark: Lei 14.133 API stream only
silver/run_id=<id>/entity=<entity>/                                    # promoted Silver (Spark Parquet/ZSTD)
silver/_rejected/run_id=<id>/                                          # a run whose gates failed
quality/silver/run_id=<id>/{report.json, diagnostics/}
manifests/silver/runs/<id>.json
tmp/spark/<id>/                                                        # Spark scratch, removed after each run
```


## Compras.gov.br ingestion

```bash
uv run procintel ingest compras --from 2026-09-10 --to 2026-09-10          # Lei 14.133 range
uv run procintel ingest compras --incremental --from 2026-09-01             # first incremental run
uv run procintel ingest compras --incremental                               # watermark - overlap .. today - lag
uv run procintel ingest compras-legacy --from 2023-12-04 --to 2023-12-04    # bounded legacy slice
uv run procintel ingest compras-catalog --kind service                      # full CATSER snapshot
uv run procintel ingest compras-catalog --kind material --code 454460       # partial CATMAT snapshot
uv run procintel import compras-csv --dataset itens --file <downloaded official CSV> \
    --source-url https://repositorio.dados.gov.br/seges/comprasgov/diario/<file>.csv
uv run procintel bronze compras --run-id <run-id>
uv run procintel quality check --source comprasgov --run-id <run-id>
```

- **Lei 14.133 (API):** discovery by Compras.gov.br modalidade (the 13 codes of Manual v2.0
  §10.1) x publication day; items and results through the `_Id` endpoints of each
  `idCompra` (no global scans). Only this stream has a watermark. The incremental end stays
  `COMPRASGOV_PUBLICATION_LAG_DAYS` (8) behind today because the source publishes with a
  delay (observed, not official). That delay is not trusted as complete: the watermark moves
  only up to the newest publication day with records. Days at the end of the window that
  are empty in every modalidade stay queried but unconfirmed, and the next run reads them
  again (see `DATA_SOURCES.md`).
- **Legacy:** `1_consultarLicitacao` with `pertence14133=false` and the items of each
  licitação; range only.
- **Catalogues:** versioned snapshots, never part of a procurement run.
- **CSV:** one official file already downloaded (never crawled or downloaded by the CLI),
  copied into Raw with its SHA-256 and mapped column by column onto the API fields.


## CNPJ registry (Receita Federal)

```bash
uv run procintel ingest cnpj                                   # latest release; or --release 2026-11
uv run procintel bronze cnpj --release 2026-11                 # scope = every eligible procurement run
uv run procintel silver build --all-eligible --cnpj-scan <scan-id>
```

- **Raw:** the official zips of one release (about 7.2 GB for the files used), with size,
  SHA-256, ETag and zip member recorded; downloads resume with `Range` while the ETag holds.
  Shareholder files are never downloaded.
- **Bronze:** each zip streamed through Arrow's CSV reader (ISO-8859-1, quoted fields), kept
  only for the CNPJs the procurement runs reference (plus their head offices) and the domain
  tables; address and contact columns dropped; malformed lines quarantined and counted; the
  scan records its scope digest and coverage.
- **Silver:** `company` (`cnpj_root:<8>`) and `establishment` (`cnpj:<14>`, the supplier key),
  typed and labelled from the release's own domain tables.


## Silver (canonical, local Spark)

```bash
uv run procintel silver build --all-eligible                      # or --input pncp:<run> --input comprasgov:<run>
uv run procintel silver quality --run-id <silver-run-id>
```

- Entities: `procurement`, `procurement_item`, `award_result`, `contract` (PNCP only),
  `supplier` (legal persons only), `buyer`, `catalog_item`, `company` and `establishment`
  (CNPJ registry, when a scan is given), and `source_provenance`.
- Merge only by reliable keys (PNCP control number, PNCP item number, result sequence);
  PNCP wins shared fields, Compras.gov.br fills PNCP nulls, disagreements are counted; no
  fuzzy matching ([ADR 0007](adr/0007-cross-source-identity-and-provenance.md)).
- Inputs must be succeeded, quality-checked, full-scope, non-sample runs. A catalogue
  snapshot of an explicit code list is allowed (missing codes then stay warnings); a
  page-capped snapshot, such as the live smoke's, is not.
- Written to a staging area, checked by the quality gates, then promoted to
  `silver/run_id=<id>/` or kept in `silver/_rejected/`; a report is always written.


## Gold and publication

```bash
uv run procintel gold build --silver-run <silver-run-id>     # dbt build: models + data tests
make dev-db                                                   # dev PostgreSQL on 127.0.0.1:15432
make publish-dev GOLD_RUN_ID=<gold-run-id>                    # atomic swap of the serving schema
```

| Mart | Grain |
|---|---|
| `fct_procurement` | procurement, with buyer, counts, totals, signal count, official portal link |
| `fct_procurement_item`, `fct_award`, `fct_contract` | item, award result, contract |
| `dim_buyer`, `dim_supplier` | buying unit; legal-person supplier with CNPJ register facts |
| `price_reference`, `award_price_position` | comparable group (same code or description **and** unit); award vs its group |
| `signal` | review signal: rule, severity, evidence, templated explanation ([methodology](methodology.md)) |
| `agg_monthly`, `search_document`, `source_provenance` | month × UF × modality; searchable text; source records |

Signals are statistical patterns for human review, **not evidence of fraud**. Publication
creates `serving_next_<n>`, loads every mart with `COPY`, adds keys and indexes (Portuguese
accent-insensitive full text on `search_document`), checks row counts against the Gold
manifest and swaps schemas in one transaction; a failure leaves the live schema untouched and
is recorded in `ops.publication`.

