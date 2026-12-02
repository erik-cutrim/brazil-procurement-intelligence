# ADR 0010: Semantic search model and vector index, chosen by a catalogue-labelled benchmark

- Status: accepted
- Date: 2026-12-01

## Context

Search combines Portuguese full text in PostgreSQL with dense retrieval over local
embeddings, fused by Reciprocal Rank Fusion (`search/query.py`). Two choices were left open:
which embedding model to serve, and whether pgvector needs an approximate index
([ADR 0003](0003-pgvector-in-postgresql.md) deferred the index until there was data to
benchmark). Both had to be decided on evidence, without paying for an API: embeddings are
computed on CPU (ONNX, fastembed), in the batch and for each query in the API process.

The benchmark needs relevance labels that do not come from the texts being searched.
`procintel eval search` builds them from the official CATMAT/CATSER catalogue: a query is
the name of a material standard (PDM) or of a service, and the relevant procurements are
those buying at least one item that the source coded under it. Buyers describe items in
their own words, so query and relevant documents share a concept, not necessarily words.
Queries with fewer than 2 or more than 50 relevant procurements are left out. Metrics are
Recall@10, MRR@10 and nDCG@10 with binary relevance; lexical retrieval runs in PostgreSQL on
the published run, exactly as in production.

## Decision

**Serve `intfloat/multilingual-e5-small`** (384 dimensions, MIT licence, 0.47 GB ONNX
export). In hybrid mode it is within 0.015 Recall@10 and 0.014 nDCG@10 of the best model,
`google/embeddinggemma-300m`, encodes a query in 4.8 ms instead of 21.2 ms, and embedded the
corpus about seven times faster (634 s against 4,439 s for the same 3,164 documents, on two
runs of the same machine). `multilingual-e5-base` is larger and scores lower than e5-small on
this corpus; `paraphrase-multilingual-MiniLM-L12-v2` is clearly behind. embeddinggemma also
comes under the Gemma terms rather than an open-source licence.

**Hybrid stays the default search mode, with its trade-off recorded.** Full text alone ranks
best at the top (MRR@10 0.856 against 0.823 for hybrid with e5-small), because catalogue names
often reuse the words buyers write; but it returns nothing for 12 of the 200 queries, and
hybrid answers all of them. Weighting the fusion towards the lexical ranks is the next
experiment, measured with the same benchmark.

**Exact search, no approximate index.** The published run holds 3,244 search documents.
An exact cosine scan for the 50 nearest neighbours takes 2.9 to 4.4 ms in PostgreSQL 18
with pgvector 0.8.6 (five `EXPLAIN ANALYZE` runs on the development database), so an HNSW
index would add build time and approximation without a latency gain. `procintel publish`
keeps `--vector-index hnsw` for a larger corpus; exact remains the default.

## Results

Run `gold-live-2b` (Compras.gov.br, live data): 200 queries, 5.17 relevant procurements per
query on average, over 3,244 search documents.

| Method | Recall@10 | MRR@10 | nDCG@10 | Queries with no result |
|---|---|---|---|---|
| Full text (PostgreSQL), 1.3 ms per query | 0.666 | 0.856 | 0.698 | 12 |
| Hybrid, e5-small | 0.656 | 0.823 | 0.646 | 0 |
| Hybrid, embeddinggemma-300m | 0.671 | 0.829 | 0.660 | 0 |
| Hybrid, e5-base | 0.647 | 0.804 | 0.626 | 0 |
| Hybrid, MiniLM-L12 | 0.606 | 0.696 | 0.548 | 0 |
| Dense only, e5-small | 0.273 | 0.440 | 0.271 | 0 |
| Dense only, embeddinggemma-300m | 0.266 | 0.392 | 0.252 | 0 |
| Dense only, e5-base | 0.215 | 0.334 | 0.207 | 0 |
| Dense only, MiniLM-L12 | 0.041 | 0.056 | 0.035 | 0 |

| Model (key) | Dimensions | Licence | Query encoding | Corpus embedding (3,164 documents) |
|---|---|---|---|---|
| `paraphrase-multilingual-MiniLM-L12-v2` (`minilm-l12`) | 384 | Apache-2.0 | 4.7 ms | cached, not timed |
| `multilingual-e5-small` (`e5-small`) | 384 | MIT | 4.8 ms | 634 s (earlier run) |
| `multilingual-e5-base` (`e5-base`) | 768 | MIT | 15.0 ms | cached, not timed |
| `embeddinggemma-300m` (`gemma-300m`) | 768 | Gemma terms | 21.2 ms | 4,439 s |

CPU only, `EMBEDDING_THREADS=4`, batches of 8, one model in memory at a time: the whole run
(four models in sequence) peaked at 4.07 GB of resident memory and took 1 h 21 min, almost
all of it embedding the corpus with embeddinggemma. The report is written under the data
root, `quality/search/eval-gold-live-2b.json` (not versioned).

## Consequences

- The model is recorded per publication (`ops.publication.embedding_model`) and served by
  `/meta/data-status`; changing it means re-embedding and republishing, never mixing models.
- Labels exist only where the source coded items against the catalogue. PNCP items carry no
  catalogue code, so the benchmark measures retrieval on Compras.gov.br procurements.
- The benchmark is repeatable on any published run:
  `procintel eval search --gold-run <id> --model <key> ...`, with the report written to
  `quality/search/eval-<run>.json`.
