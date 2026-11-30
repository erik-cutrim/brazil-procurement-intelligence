"""Query embeddings for semantic search, with the model the current publication used.

The model is loaded on first use (ONNX files are read from ``EMBEDDING_MODELS_DIR``) and kept
for the process. If it cannot be loaded, search falls back to lexical and says so.
"""

import logging
import threading
from pathlib import Path

import numpy as np

from procurement_intel.search.embedder import Embedder, Matrix
from procurement_intel.search.models import get_model

logger = logging.getLogger(__name__)


class QueryEncoder:
    def __init__(self, models_dir: Path) -> None:
        self.models_dir = models_dir
        self._lock = threading.Lock()
        self._loaded: dict[str, Embedder | None] = {}

    def _embedder(self, model_key: str) -> Embedder | None:
        with self._lock:
            if model_key not in self._loaded:
                try:
                    self._loaded[model_key] = Embedder(get_model(model_key), self.models_dir)
                except Exception:
                    logger.exception("embedding model unavailable", extra={"model": model_key})
                    self._loaded[model_key] = None
            return self._loaded[model_key]

    def encode(self, model_key: str, text: str) -> Matrix | None:
        embedder = self._embedder(model_key)
        if embedder is None:
            return None
        vector: Matrix = np.asarray(embedder.embed_query(text), dtype=np.float32)
        return vector
