"""Embedding models the project can use, with the prompts each one expects."""

from dataclasses import dataclass


@dataclass(frozen=True)
class CustomSource:
    """A Hugging Face ONNX export not built into fastembed, registered at load time."""

    hf_repo: str
    model_file: str
    size_gb: float


@dataclass(frozen=True)
class EmbeddingModel:
    key: str  # short identifier used in paths, CLI options and ops.publication
    name: str  # model name (fastembed / Hugging Face)
    dim: int
    query_prefix: str
    document_prefix: str
    licence: str
    custom: CustomSource | None = None


MODELS: dict[str, EmbeddingModel] = {
    model.key: model
    for model in (
        EmbeddingModel(
            "minilm-l12",
            "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2",
            384,
            "",
            "",
            "apache-2.0",
        ),
        EmbeddingModel(
            "e5-small",
            "intfloat/multilingual-e5-small",
            384,
            "query: ",
            "passage: ",
            "mit",
            CustomSource("intfloat/multilingual-e5-small", "onnx/model.onnx", 0.47),
        ),
        EmbeddingModel(
            "e5-base",
            "intfloat/multilingual-e5-base",
            768,
            "query: ",
            "passage: ",
            "mit",
            CustomSource("intfloat/multilingual-e5-base", "onnx/model.onnx", 1.11),
        ),
        EmbeddingModel(
            "gemma-300m",
            "google/embeddinggemma-300m",
            768,
            "task: search result | query: ",
            "title: none | text: ",
            "gemma",
        ),
    )
}


def get_model(key: str) -> EmbeddingModel:
    try:
        return MODELS[key]
    except KeyError:
        raise ValueError(f"unknown embedding model {key!r}; known: {sorted(MODELS)}") from None
