"""`procintel embed`: embeddings of a Gold run's search documents, with a content cache.

Layout (under DATA_ROOT)::

    embeddings/model=<key>/cache/part-<n>.parquet              # text_sha256 -> vector
    embeddings/model=<key>/gold_run=<id>/search_embedding.parquet
    embeddings/model=<key>/gold_run=<id>/manifest.json

A document is embedded once per model and text: later Gold runs reuse the cached vector of
every unchanged text (``text_sha256`` comes from Gold), so a daily refresh only embeds what
is new or changed.
"""

import time
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Literal

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel, ConfigDict

from procurement_intel.gold.build import load_gold
from procurement_intel.ingestion.bronze_common import write_parquet
from procurement_intel.ingestion.files import atomic_write_json
from procurement_intel.ingestion.http import WallClock, utc_now
from procurement_intel.ingestion.run import RunStatus
from procurement_intel.search.embedder import Matrix, TextEncoder
from procurement_intel.search.models import EmbeddingModel


class EmbeddingManifest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    format_version: Literal[1] = 1
    gold_run_id: str
    model: str
    model_name: str
    dim: int
    documents: int
    cache_hits: int
    computed: int
    path: str
    sha256: str
    seconds: float
    finished_at: datetime


def model_dir(data_root: Path, model: EmbeddingModel) -> Path:
    return data_root / "embeddings" / f"model={model.key}"


def run_dir(data_root: Path, model: EmbeddingModel, gold_run_id: str) -> Path:
    return model_dir(data_root, model) / f"gold_run={gold_run_id}"


def load_embedding_manifest(
    data_root: Path, model: EmbeddingModel, gold_run_id: str
) -> EmbeddingManifest | None:
    path = run_dir(data_root, model, gold_run_id) / "manifest.json"
    return EmbeddingManifest.model_validate_json(path.read_bytes()) if path.exists() else None


def _vector_type(model: EmbeddingModel) -> pa.DataType:
    return pa.list_(pa.float32(), model.dim)


def load_cache(data_root: Path, model: EmbeddingModel) -> dict[str, Matrix]:
    cache: dict[str, Matrix] = {}
    for part in sorted((model_dir(data_root, model) / "cache").glob("part-*.parquet")):
        table = pq.read_table(part)
        vectors = np.asarray(table["embedding"].to_pylist(), dtype=np.float32)
        for sha, vector in zip(table["text_sha256"].to_pylist(), vectors, strict=True):
            cache[sha] = vector
    return cache


def build_embeddings(
    data_root: Path,
    gold_run_id: str,
    encoder: TextEncoder,
    *,
    batch_size: int = 256,
    wall_clock: WallClock = utc_now,
    progress: Callable[[int, int], None] | None = None,
) -> EmbeddingManifest:
    """Embed every search document of a succeeded Gold run (cached texts are reused)."""
    model = encoder.model
    gold = load_gold(data_root, gold_run_id)
    if gold is None or gold.status is not RunStatus.SUCCEEDED:
        raise ValueError(f"Gold run {gold_run_id} is not a succeeded run")
    started = time.monotonic()
    documents = pq.read_table(
        data_root / gold.outputs["search_document"].path,
        columns=["document_id", "text_sha256", "body"],
    )
    ids = documents["document_id"].to_pylist()
    hashes = documents["text_sha256"].to_pylist()
    bodies = documents["body"].to_pylist()
    cache = load_cache(data_root, model)
    missing = sorted({h for h in hashes if h not in cache})
    text_of = dict(zip(hashes, bodies, strict=True))
    computed: dict[str, Matrix] = {}
    for start in range(0, len(missing), batch_size):
        chunk = missing[start : start + batch_size]
        vectors = encoder.embed_documents([text_of[h] for h in chunk])
        computed.update(zip(chunk, vectors, strict=True))
        if progress:
            progress(min(start + batch_size, len(missing)), len(missing))
    if computed:
        cache_dir = model_dir(data_root, model) / "cache"
        part = cache_dir / f"part-{int(wall_clock().timestamp() * 1000)}.parquet"
        write_parquet(
            part,
            pa.table(
                {
                    "text_sha256": pa.array(list(computed), pa.string()),
                    "embedding": pa.array(
                        [v.tolist() for v in computed.values()], _vector_type(model)
                    ),
                }
            ),
        )
        cache.update(computed)
    output = run_dir(data_root, model, gold_run_id) / "search_embedding.parquet"
    sha = write_parquet(
        output,
        pa.table(
            {
                "document_id": pa.array(ids, pa.string()),
                "text_sha256": pa.array(hashes, pa.string()),
                "embedding": pa.array([cache[h].tolist() for h in hashes], _vector_type(model)),
            }
        ),
    )
    manifest = EmbeddingManifest(
        gold_run_id=gold_run_id,
        model=model.key,
        model_name=model.name,
        dim=model.dim,
        documents=len(ids),
        cache_hits=len(set(hashes)) - len(missing),
        computed=len(missing),
        path=output.relative_to(data_root).as_posix(),
        sha256=sha,
        seconds=round(time.monotonic() - started, 3),
        finished_at=wall_clock(),
    )
    atomic_write_json(output.parent / "manifest.json", manifest.model_dump(mode="json"))
    return manifest
