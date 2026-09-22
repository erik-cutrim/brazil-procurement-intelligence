# Security

## Reporting a vulnerability

Report suspected vulnerabilities privately to the repository owner
([@erik-cutrim](https://github.com/erik-cutrim)). Do not open a public issue. Include
the affected component, how to reproduce it and the impact you expect.

## Current posture (Stage 1)

- Only the Caddy gateway is published on the host, bound to `127.0.0.1`.
  API, web and PostgreSQL are reachable only on compose networks; PostgreSQL's network
  is `internal` (no outbound access) and has no host port.
- The API exposes read-only health and version endpoints. There are no write, ingestion
  or admin endpoints; readiness failures return a generic body and log details server-side.
- Containers run without `privileged`, host networking or the Docker socket.
  API and web run as non-root users with a read-only root filesystem, all Linux
  capabilities dropped and `no-new-privileges`; Caddy keeps only `NET_BIND_SERVICE`.
- Secrets live in `.env` (git-ignored, mode 600). `make env` generates a random
  database password; `.env.example` contains no secret, and compose refuses to start
  without a password. The API has no default credential.
- Dependencies are locked (`uv.lock`, `package-lock.json`), Python releases younger than
  7 days are not resolved, container images and GitHub Actions are pinned by digest/SHA,
  and CI runs with read-only repository permissions.

## Ingestion (Stage 2)

- `procintel` is a local batch CLI. There is no ingestion endpoint and no network listener.
- Only public GET requests are made to the official PNCP hosts. TLS certificates are always
  verified, and no credentials exist or are sent. Redirects are not followed.
- Response bodies are never logged. Logs carry the URL, status, attempt, duration and
  error category.
- Run IDs are validated before they become path components (no path traversal).
- Raw, Bronze, quarantine and manifests live under `DATA_ROOT` (`/data/` is git-ignored).
  They can contain natural-person supplier data from PNCP, so treat `DATA_ROOT` as
  confidential. Quarantine previews redact supplier identifiers and names.

## Known limitations

- The database password reaches the containers as an environment variable, which is
  visible to anyone with Docker access on the host.
- There is no TLS inside the stack; it is designed to sit behind the host's reverse proxy,
  which is not configured for this project yet.
