# Deployment and operations

The stack runs on the shared VPS described in [ADR 0004](adr/0004-caddy-gateway-on-shared-vps.md):
one compose project (`brazil-procurement-intelligence`), the gateway published on
`127.0.0.1:18080`, and the host-level Caddy terminating TLS. Nothing here changes other
projects on the host; the steps that touch the host (Caddy site block, systemd timer) need
the owner's approval when they are done.

## Services

| Service | Kind | Notes |
|---|---|---|
| `postgres` | long-running | internal `data` network only; volume `postgres_data` |
| `api` | long-running | read-only transactions, statement timeout; ONNX model in volume `models` |
| `web` | long-running | server-rendered pages; calls `http://api:8000` |
| `caddy` | long-running | the stack's gateway on `127.0.0.1:18080` |
| `pipeline` | on demand (`--profile batch`) | ingestion → Bronze → CNPJ scan → Silver → Gold → embeddings → publication; volume `pipeline_data` (or `DATA_DIR`); image ≈ 2.5 GB (Java 21 for Spark, PySpark, dbt, ONNX Runtime) |

## First deployment

```bash
git clone https://github.com/erik-cutrim/brazil-procurement-intelligence.git
cd brazil-procurement-intelligence
make env                                    # .env with a random POSTGRES_PASSWORD
sed -i 's/^APP_ENV=.*/APP_ENV=production/' .env
docker compose build
docker compose --profile batch build pipeline
docker compose up -d --wait
```

Load the first data (the API answers 503 until a publication exists):

```bash
docker compose --profile batch run --rm pipeline refresh --bootstrap-from 2026-11-24
curl -s http://127.0.0.1:18080/api/v1/meta/data-status
```

`--bootstrap-from` sets the first publication day for a source without a watermark. At the
default pace (2 concurrent requests, ≥ 0.5 s between request starts) one PNCP day measured
about 1.5 requests per second; a full day with every modalidade is several hours, so start
with a short window and let the daily refresh extend it. The first refresh also downloads the
latest CNPJ release (about 7 GB) and the embedding model (about 0.5 GB).

## Public address (host Caddy)

A site block on the host's Caddy, pointing at the loopback gateway:

```caddyfile
compras.example.com {
	encode zstd gzip
	reverse_proxy 127.0.0.1:18080
}
```

Reload the host Caddy after checking the configuration (`caddy validate`). The stack's own
Caddy stays HTTP-only on loopback.

## Daily refresh

`infra/systemd/bpi-refresh.service` and `.timer` run the refresh at 03:30 (America/Sao_Paulo):

```bash
sudo cp infra/systemd/bpi-refresh.{service,timer} /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now bpi-refresh.timer
systemctl list-timers bpi-refresh.timer
journalctl -u bpi-refresh.service -n 200
```

Each refresh writes a report to `manifests/refresh/<id>.json` in the pipeline volume. A step
that fails stops the refresh and leaves the live publication untouched; the next run resumes
from the watermarks.

## Operations

- **Health:** `GET /api/v1/health/ready` (database), `GET /api/v1/meta/data-status`
  (publication id, Gold and Silver runs, coverage window, embedding model).
- **Rollback:** republish an earlier Gold run:
  `docker compose --profile batch run --rm pipeline publish --gold-run <id> --embedding-model e5-small`.
- **Failed publications** are rows with `status = 'failed'` in `ops.publication`, with the
  error; the live schema is never modified in place.
- **Disk:** each CNPJ release keeps about 7 GB of zips in Raw; delete releases older than the
  one in use once a newer scan has been published. Raw, Bronze and Silver runs grow with the
  ingested window (megabytes per day at the current scope).
- **Source politeness:** request pacing and budgets are in `IngestionSettings` and
  `RefreshOptions`; neither source documents a rate limit, so the defaults stay conservative.
