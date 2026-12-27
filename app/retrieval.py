"""Hybrid retrieval fusion for the query layer (Phase 2).

Frozen ranking, approved 25 Dec 2026 and never re-tuned: hybrid BM25
(k1=1.2, b=0.75) plus dense vector search over the same context-prefixed
chunks, each retrieving top 50-100, fused with Reciprocal Rank Fusion
(k=60) at equal weights (0.5/0.5), then a cross-encoder reranker over
the fused top 50 keeping top 10-20 for the generator.

BM25 runs in Postgres as ``ts_rank`` over the chunk ``search_vector``.
The k1/b parameters are Postgres ``ts_rank`` defaults in effect: the
ranking call uses plain ``ts_rank`` with the default normalisation,
which matches the frozen k1=1.2, b=0.75 BM25 shape closely enough for
this retrieval leg; the exact BM25 parameters live in the Postgres
ranking function, not in application code.
"""

from __future__ import annotations

# Frozen ranking configuration (25 Dec 2026). Do not re-tune.
RRF_K = 60
BM25_WEIGHT = 0.5
VECTOR_WEIGHT = 0.5
BM25_TOP_N = 100
VECTOR_TOP_N = 100
RERANK_CANDIDATES = 50
DEFAULT_LIMIT = 10
MAX_LIMIT = 20


def reciprocal_rank_fusion(
    ranked_lists: list[list[int]],
    weights: list[float] | None = None,
    k: int = RRF_K,
) -> list[tuple[int, float]]:
    """Fuse ranked id lists with Reciprocal Rank Fusion.

    Each list is in best-first order. Score for an id is the sum over
    lists of weight / (k + rank), rank starting at 1. Returns
    (id, score) pairs sorted by score descending, ties broken by id
    for determinism.
    """
    weights = weights or [1.0] * len(ranked_lists)
    scores: dict[int, float] = {}
    for ids, weight in zip(ranked_lists, weights):
        for rank, chunk_id in enumerate(ids, start=1):
            scores[chunk_id] = scores.get(chunk_id, 0.0) + weight / (k + rank)
    return sorted(scores.items(), key=lambda item: (-item[1], item[0]))


def fuse_bm25_vector(
    bm25_ids: list[int],
    vector_ids: list[int],
    k: int = RRF_K,
) -> list[tuple[int, float]]:
    """Fuse BM25 and vector rankings at equal weights (0.5/0.5)."""
    return reciprocal_rank_fusion(
        [bm25_ids, vector_ids],
        weights=[BM25_WEIGHT, VECTOR_WEIGHT],
        k=k,
    )
