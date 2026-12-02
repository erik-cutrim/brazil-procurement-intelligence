"""Text embeddings on CPU (fastembed / ONNX Runtime), L2-normalised so cosine = dot product."""

import os
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Protocol

import numpy as np
import numpy.typing as npt

from procurement_intel.search.models import EmbeddingModel

type Matrix = npt.NDArray[np.float32]


class TextEncoder(Protocol):
    model: EmbeddingModel

    def embed_documents(self, texts: Sequence[str]) -> Matrix: ...

    def embed_query(self, text: str) -> Matrix: ...


def normalise(vectors: Matrix) -> Matrix:
    norms = np.linalg.norm(vectors, axis=1, keepdims=True)
    return (vectors / np.where(norms == 0, 1, norms)).astype(np.float32)


class Embedder:
    """One loaded model. Loading downloads the ONNX files into ``cache_dir`` once."""

    def __init__(
        self, model: EmbeddingModel, cache_dir: Path, *, threads: int | None = None
    ) -> None:
        from fastembed import TextEmbedding

        if model.custom is not None:
            _register(model)
        self.model = model
        self._encoder = TextEmbedding(
            model_name=model.name,
            cache_dir=str(cache_dir),
            threads=threads if threads is not None else _default_threads(),
        )

    def _embed(self, texts: Iterable[str], batch_size: int) -> Matrix:
        rows = list(self._encoder.embed(list(texts), batch_size=batch_size))
        if not rows:
            return np.zeros((0, self.model.dim), dtype=np.float32)
        return normalise(np.vstack(rows).astype(np.float32))

    # Small batches bound ONNX Runtime's activation memory (512-token documents); throughput
    # on CPU barely changes above 8.
    def embed_documents(self, texts: Sequence[str], batch_size: int = 8) -> Matrix:
        return self._embed((self.model.document_prefix + t for t in texts), batch_size)

    def embed_query(self, text: str) -> Matrix:
        vector: Matrix = self._embed([self.model.query_prefix + text], 1)[0]
        return vector


def _default_threads() -> int:
    """EMBEDDING_THREADS, else half the CPUs (at most 4): leaves room for other processes."""
    configured = os.environ.get("EMBEDDING_THREADS")
    if configured:
        return max(1, int(configured))
    return max(1, min(4, (os.cpu_count() or 2) // 2))


_REGISTERED: set[str] = set()


def _register(model: EmbeddingModel) -> None:
    from fastembed import TextEmbedding
    from fastembed.common.model_description import ModelSource, PoolingType

    if model.name in _REGISTERED or model.custom is None:
        return
    TextEmbedding.add_custom_model(
        model=model.name,
        pooling=PoolingType.MEAN,
        normalization=True,
        sources=ModelSource(hf=model.custom.hf_repo),
        dim=model.dim,
        model_file=model.custom.model_file,
        description=f"{model.name} (ONNX export of the Hugging Face repository)",
        license=model.licence,
        size_in_gb=model.custom.size_gb,
    )
    _REGISTERED.add(model.name)
