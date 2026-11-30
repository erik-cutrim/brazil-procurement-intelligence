"""Search (Stage 6): local text embeddings, hybrid retrieval and its evaluation.

Embeddings are computed on CPU with ONNX models (fastembed); no external API is called and
no generated text is ever served. Retrieval SQL lives in ``query.py`` so the API and the
benchmark run exactly the same queries (ADR 0010).
"""
