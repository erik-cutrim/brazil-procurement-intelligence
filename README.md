# Brazil Procurement Intelligence

**English** · [Português (Brasil)](README.pt-BR.md)

Brazilian public procurement open data turned into a searchable, analysable and traceable
dataset. Every fact served can be traced back to the official record it came from.

The project reads the national procurement portal (PNCP), the federal purchasing system
(Compras.gov.br) and Receita Federal's company register (CNPJ). It integrates them only
through official identifiers, tests every layer, and serves the result through a read-only
API and a web interface in Portuguese and English with hybrid (keyword + semantic) search.
Review signals (prices far above comparable purchases, suppliers with an irregular register,
companies opened just before winning) are computed with public, documented rules. They point
at patterns worth a second look, **never at fraud**.

![Procurement dossier: fields, items with price position, review signal and source records](docs/images/procurement.png)

## What it does

- **Ingests** the official APIs and files into an immutable **Raw** layer (every response kept
  as received, with SHA-256), then typed **Bronze** Parquet through executable source
  contracts: invalid records are quarantined and counted, never dropped.
- **Integrates** sources in a canonical **Silver** layer (local PySpark): records of different
  sources merge only by reliable keys (PNCP control number, item number, result sequence,
  CNPJ), with PNCP precedence, counted conflicts and one provenance row per source record.
- **Enriches** suppliers and buyers with the CNPJ register (status, activity start, CNAE,
  size, Simples/MEI), streaming a 7 GB monthly release and keeping only the referenced CNPJs.
- **Models** query-shaped **Gold** marts with dbt on DuckDB: robust price references per
  comparable group (same catalogue code and the same unit), review signals with their
  evidence, monthly aggregates and search documents, all covered by data tests.
- **Publishes** a Gold run into PostgreSQL atomically: a complete new schema is loaded,
  checked and swapped in one transaction.
- **Searches** with Portuguese accent-insensitive full text, local CPU embeddings (ONNX,
  pgvector) and Reciprocal Rank Fusion, evaluated against queries labelled by the official
  catalogue.

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    PNCP[PNCP API]
    CG[Compras.gov.br API + CSV]
    RF[Receita Federal CNPJ releases]
  end
  subgraph Batch["Batch (procintel CLI / pipeline image)"]
    RAW[(Raw: responses + SHA-256)]
    BR[(Bronze: Parquet, contracts, quarantine)]
    SI[(Silver: canonical entities, Spark)]
    GO[(Gold: dbt on DuckDB, data tests)]
    EM[(Embeddings: ONNX on CPU, cached)]
  end
  subgraph Serving
    PG[(PostgreSQL 18 + pgvector)]
    API[FastAPI, read-only]
    WEB[Next.js, pt-BR + en]
    CADDY[Caddy gateway]
  end
  PNCP --> RAW
  CG --> RAW
  RF --> RAW
  RAW --> BR --> SI --> GO --> PG
  GO --> EM --> PG
  PG --> API --> WEB
  CADDY --> API
  CADDY --> WEB
```

A modular monolith in one repository ([ADR 0001](docs/adr/0001-modular-monolith.md)): one
Python package with the `procintel` CLI, a dbt project, a FastAPI app and a Next.js app, run
by one compose project. More in [docs/architecture/overview.md](docs/architecture/overview.md).

## Engineering decisions worth reading

| Decision | Where |
|---|---|
| File-based Raw/Bronze state: run manifests, resumable checkpoints, watermarks that only move on complete runs | [ADR 0005](docs/adr/0005-file-based-ingestion-state.md) |
| Local batch Spark for Silver (no cluster), Spark never on the request path | [ADR 0006](docs/adr/0006-local-batch-spark-for-silver.md) |
| Cross-source identity only through official keys; precedence and conflicts recorded | [ADR 0007](docs/adr/0007-cross-source-identity-and-provenance.md) |
| CNPJ enrichment scoped to referenced companies, minimised, no CPF in any Silver name | [ADR 0008](docs/adr/0008-cnpj-registry-enrichment.md) |
| Gold with dbt on DuckDB; atomic schema-swap publication | [ADR 0009](docs/adr/0009-gold-dbt-duckdb-and-atomic-publication.md) |
| Embedding model and vector index chosen by a catalogue-labelled benchmark | [ADR 0010](docs/adr/0010-semantic-search-model-and-index.md) |
| Price comparison and review-signal rules | [docs/methodology.md](docs/methodology.md) |

## Search quality

On 200 catalogue-labelled queries over the 3,244 documents of the live run `gold-live-2b`
(5.2 relevant procurements per query on average; method and costs in
[ADR 0010](docs/adr/0010-semantic-search-model-and-index.md)):

| Method | Recall@10 | MRR@10 | nDCG@10 | Queries with no result |
|---|---|---|---|---|
| Full text (PostgreSQL) | 0.666 | **0.856** | **0.698** | 12 |
| Hybrid, e5-small (served) | 0.656 | 0.823 | 0.646 | 0 |
| Hybrid, embeddinggemma-300m | **0.671** | 0.829 | 0.660 | 0 |
| Hybrid, e5-base | 0.647 | 0.804 | 0.626 | 0 |
| Hybrid, MiniLM-L12 | 0.606 | 0.696 | 0.548 | 0 |
| Semantic only, e5-small | 0.273 | 0.440 | 0.271 | 0 |

Catalogue names often reuse the words buyers write, so full text alone already ranks best at
the top. Hybrid search trades a little of that precision for never returning an empty page.
e5-small is served: it is within 0.015 Recall@10 of the best model, encodes a query in 4.8 ms
instead of 21 ms and embeds the corpus about seven times faster.

## Run it

Prerequisites: Docker with Compose v2, [uv](https://docs.astral.sh/uv/) 0.12.17 (Python 3.13
is installed by uv), Node.js 22, Java 17 or 21 (local Spark), GNU Make.

```bash
make bootstrap          # locked Python and web dependencies; .env with a random DB password
make pipeline-sample    # offline: fixtures -> Bronze -> CNPJ scan -> Spark Silver -> dbt Gold
make serve              # postgres, api, web and caddy; waits until all are healthy
make smoke              # web and API through the gateway
```

Open <http://127.0.0.1:18080>. The API answers `503` until a Gold run is published. To
publish the sample into a development database:

```bash
make dev-db                                       # PostgreSQL on 127.0.0.1:15432 (separate project)
DATA_ROOT=data/sample uv run procintel embed --gold-run sample --model e5-small
DATA_ROOT=data/sample make publish-dev GOLD_RUN_ID=sample
```

Live data: `make refresh FROM=2026-11-24` runs the daily batch on the host against the
development database (ingestion from each watermark, Bronze, CNPJ scan, Silver, Gold,
embeddings, publication). In deployment the same batch runs in the `pipeline` image
([docs/deploy.md](docs/deploy.md)).

| Target | What it does |
|---|---|
| `make lint` / `make test` | Ruff, mypy (strict), ESLint, TypeScript / pytest (unit, contract, Spark, dbt) |
| `make test-serving` | PostgreSQL tests: publication, search, API (uses `make dev-db`) |
| `make ingest-pncp` / `make ingest-compras` | incremental ingestion + Bronze + checks (`FROM=` bootstraps) |
| `make ingest-cnpj` | latest CNPJ release (~7 GB) and the scan for referenced CNPJs |
| `make silver` / `make gold` | Silver from every eligible run (`CNPJ_SCAN=`) / Gold of a Silver run |
| `make refresh` | the whole daily batch on the host |
| `make source-smoke-pncp` / `make source-smoke-compras` | tiny live checks of the sources |

Every stage, its options and its on-disk layout: [docs/pipeline.md](docs/pipeline.md).

## API

All read-only (`GET`), under `/api/v1`, OpenAPI at `/api/v1/docs`:

| Path | Purpose |
|---|---|
| `/health/live`, `/health/ready`, `/meta/version` | probes and version |
| `/meta/data-status` | the publication served: runs, row counts, coverage, embedding model |
| `/search?q=&mode=hybrid\|lexical\|semantic&uf=&modality=` | ranked procurements with both ranks |
| `/procurements`, `/facets` | browsing with filters |
| `/procurements/{id}` | items, awards and price positions, contracts, signals, source records |
| `/suppliers/{id}`, `/buyers/{id}` | CNPJ register facts, activity, signals |
| `/signals`, `/prices/groups/{id}`, `/stats/overview` | review signals, a price group, overview |

## Data, provenance and personal data

Only public data is used: PNCP, Compras.gov.br and the CNPJ open data
([DATA_SOURCES.md](DATA_SOURCES.md), [DATA_LICENSES.md](DATA_LICENSES.md),
[ATTRIBUTION.md](ATTRIBUTION.md)). Every canonical row has one provenance row per source
record (run, Raw file and its SHA-256, fetch time), shown on each page.

Natural-person suppliers keep only their type in Silver: no CPF, no name. The CPF that the
register embeds in individual entrepreneurs' company names is removed, shareholder files are
never downloaded, and register addresses, phones and e-mails never leave Raw.

## Repository layout

```
src/procurement_intel/      ingestion (pncp, comprasgov, cnpj), silver, gold, serving, search, refresh, CLI
transform/gold/             dbt project: staging, intermediate, marts, data tests
apps/api/                   FastAPI application and its tests
apps/web/                   Next.js application (pt-BR and English)
spark/jobs/                 thin Spark batch entrypoints
tests/                      unit, contract, Silver (Spark), Gold (dbt), serving (PostgreSQL)
infra/                      Dockerfiles (api, web, pipeline), Caddy, PostgreSQL init, systemd units
docs/                       ADRs, architecture, pipeline reference, methodology, deployment
```

## Limits

The coverage is the ingested window, not the national history. Not ingested: PNCP annual
plans (PCA), price-registration intentions (IRP), atas and documents; Compras.gov.br ARP,
price research, contracts module, SICAF. Register facts are those of one monthly release.
PNCP items carry no link to the federal catalogue, so their prices are compared by identical
description only.

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md). Code licence:
[MIT](LICENSE); the data keeps each source's terms ([DATA_LICENSES.md](DATA_LICENSES.md)).
