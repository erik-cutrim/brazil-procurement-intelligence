"""A deterministic stand-in for an embedding model (hashed bag of words, no downloads)."""

import hashlib
import re
from collections.abc import Sequence

import numpy as np

from procurement_intel.search.embedder import Matrix, normalise
from procurement_intel.search.models import EmbeddingModel

FAKE_MODEL = EmbeddingModel("fake-16", "test/hashed-bag-of-words", 16, "q: ", "d: ", "test")


class HashedBagOfWords:
    model = FAKE_MODEL

    def __init__(self) -> None:
        self.documents_embedded = 0

    def _vector(self, text: str) -> Matrix:
        vector = np.zeros(self.model.dim, dtype=np.float32)
        for word in re.findall(r"\w+", text.lower()):
            vector[int(hashlib.sha256(word.encode()).hexdigest(), 16) % self.model.dim] += 1
        return vector

    def embed_documents(self, texts: Sequence[str]) -> Matrix:
        self.documents_embedded += len(texts)
        return normalise(np.vstack([self._vector(t) for t in texts]))

    def embed_query(self, text: str) -> Matrix:
        vector: Matrix = normalise(self._vector(text)[None, :])[0]
        return vector
