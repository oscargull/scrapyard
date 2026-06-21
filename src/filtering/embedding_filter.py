#!/usr/bin/env python3
"""Layer 2 relevance filtering: embedding cosine similarity (dec-012)

computes/compares item embeddings against a subscription's cached reference
embedding. operates only on normalized envelopes -- platform-agnostic

the reference embedding is computed once at sync time and persisted in SQLite;
this module just compares. item embeddings are computed by the processor via
EmbeddingsClient, or here if called directly with a client
"""

from __future__ import annotations

from typing import Optional

import numpy as np


def cosine_similarity(a: list[float], b: list[float]) -> float:
    """cosine similarity between two float vectors via numpy"""
    va = np.asarray(a, dtype=np.float64)
    vb = np.asarray(b, dtype=np.float64)
    norm_a = np.linalg.norm(va)
    norm_b = np.linalg.norm(vb)
    if norm_a == 0.0 or norm_b == 0.0:
        return 0.0
    return float(np.dot(va, vb) / (norm_a * norm_b))


def score_similarity(
    envelope: dict,
    reference_embedding: list[float],
    item_embedding: Optional[list[float]] = None,
) -> float:
    """cosine similarity against a subscription's reference embedding

    pass item_embedding if already computed; otherwise reads envelope["embedding"]
    """

    emb = item_embedding or envelope.get("embedding")
    if emb is None:
        raise ValueError(
            "No item embedding available -- the processor must compute "
            "embeddings before calling score_similarity, or pass item_embedding"
        )
    return cosine_similarity(emb, reference_embedding)


def passes_threshold(score: float, threshold: float) -> bool:
    return score >= threshold
