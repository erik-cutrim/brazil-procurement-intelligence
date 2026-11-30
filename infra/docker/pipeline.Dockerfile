# syntax=docker/dockerfile:1
# Batch pipeline image: ingestion, local Spark (Silver), dbt on DuckDB (Gold), embeddings,
# publication. Run on demand (`docker compose --profile batch run --rm pipeline <command>`),
# never as a long-running service. Build context: repository root.

FROM ghcr.io/astral-sh/uv:0.12.17@sha256:10787c682e4184e4f290de1171fd4703dc63de99221f10fe1c99002ce7fa9acc AS uv

FROM python:3.13.15-slim-trixie@sha256:8d9d0b8bcf6506481eae4907c18f5e3e7902e629f5f6d684f9e7c32e85e3ddf0 AS builder
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0 \
    UV_PROJECT_ENVIRONMENT=/opt/venv
WORKDIR /src
COPY pyproject.toml uv.lock .python-version ./
COPY apps/api/pyproject.toml apps/api/pyproject.toml
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-workspace --package procurement-intel \
      --extra ingestion --extra silver --extra gold --extra serving --extra search
COPY src src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-editable --package procurement-intel \
      --extra ingestion --extra silver --extra gold --extra serving --extra search

FROM python:3.13.15-slim-trixie@sha256:8d9d0b8bcf6506481eae4907c18f5e3e7902e629f5f6d684f9e7c32e85e3ddf0 AS runtime
# Spark 4.0 runs on Java 17 or 21; Debian trixie ships 21.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 app \
    && useradd --system --uid 10001 --gid app --create-home --shell /usr/sbin/nologin app \
    && mkdir -p /data /models && chown app:app /data /models
COPY --from=builder /opt/venv /opt/venv
COPY transform/gold /opt/transform/gold
ENV PATH=/opt/venv/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DATA_ROOT=/data \
    GOLD_PROJECT_DIR=/opt/transform/gold \
    EMBEDDING_MODELS_DIR=/models \
    HF_HOME=/models/huggingface \
    HF_HUB_DISABLE_TELEMETRY=1 \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    DO_NOT_TRACK=1
WORKDIR /data
USER app
ENTRYPOINT ["procintel"]
CMD ["--help"]
