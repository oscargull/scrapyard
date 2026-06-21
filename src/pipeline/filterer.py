#!/usr/bin/env python3
"""two-layer relevance filtering, extracted from the processor

the ``Filterer`` owns the gate logic (dec-012):
  1. determine eligible subscriptions (source match)
  2. for each eligible subscription:
     a. ``gated=false`` -> passes immediately (ungated)
     b. Layer 1 (keyword) -> fail = skip this subscription
     c. Layer 2 (embedding) -> only if embedding.enabled, fail = skip
  3. items passing Layer 1 for at least one embedding-enabled subscription
     are collected so the caller can batch-embed them

batching and publishing stay in the processor -- the filterer is pure and
deterministic given a registry. that makes it independently testable: mock
the embeddings client and the registry, verify matching logic alone
"""

from __future__ import annotations

import logging
from typing import Optional

from settings import settings
from filtering.embedding_filter import score_similarity, passes_threshold
from filtering.embeddings_client import EmbeddingsClient
from models.subscription import SubscriptionRegistry, LoadedSubscription

logger = logging.getLogger(__name__)


class Filterer:
    """applies the two-layer filter against the subscription registry"""

    def __init__(
        self,
        registry: SubscriptionRegistry,
        embeddings_client: Optional[EmbeddingsClient] = None,
    ):
        self._registry = registry
        self._embeddings = embeddings_client

    async def filter(self, envelopes: list[dict]) -> dict:
        """run the gate logic over a batch of envelopes

        returns a result dict:
            {
              "published": [(active_sub, envelope), ...],
              "needs_embedding": [(envelope, [active_sub, ...]), ...],
            }

        ``published`` holds subscriptions whose envelopes pass Layer 1 only (or
        are ungated) and are ready to publish immediately. ``needs_embedding``
        holds envelopes that passed Layer 1 for at least one embedding-enabled
        subscription and must go through Layer 2 (the caller batch-embeds,
        then calls ``score_embedding``)
        """
        published: list[tuple[LoadedSubscription, dict]] = []
        needs_embedding: list[tuple[dict, list[LoadedSubscription]]] = []

        for envelope in envelopes:
            source = envelope.get("source", "")
            eligible = self._registry.for_source(source)
            if not eligible:
                continue

            matched: list[LoadedSubscription] = []
            has_embedding_sub = False

            for sub in eligible:
                if not sub.gated:
                    matched.append(sub)
                    continue

                if not sub.keyword_filter(source)(envelope.get("content", "")):
                    continue

                if sub.embedding_enabled:
                    has_embedding_sub = True

                matched.append(sub)

            if not matched:
                continue

            # ungated / Layer-1-only subscriptions can publish immediately
            for sub in matched:
                if not sub.embedding_enabled:
                    published.append((sub, envelope))

            if has_embedding_sub:
                embedding_subs = [s for s in matched if s.embedding_enabled]
                needs_embedding.append((envelope, embedding_subs))

        return {"published": published, "needs_embedding": needs_embedding}

    async def score_and_publish(
        self,
        needs_embedding: list[tuple[dict, list[LoadedSubscription]]],
        publish_cb,
    ) -> None:
        """batch-embed Layer-2 candidates, score, and publish matches

        ``publish_cb`` is a callable ``(active_sub, envelope) -> None`` (typically
        ``Pipeline._publish``) so the filterer stays free of broker concerns.
        failed embedding batches are reported to the caller via the return
        value for diagnostic dumping; the caller owns persistence policy
        """
        if not needs_embedding or self._embeddings is None:
            return

        texts = [env["content"] for env, _ in needs_embedding]
        try:
            vectors = await self._embeddings.embed_batch(texts)
        except Exception as exc:
            raise EmbeddingBatchError(str(exc), needs_embedding) from exc

        for (envelope, embedding_subs), vector in zip(
            needs_embedding, vectors, strict=True
        ):
            envelope["embedding"] = vector
            envelope["embedding_model"] = settings.embeddings.model

            for sub in embedding_subs:
                ref = sub.reference_embedding
                if ref is None:
                    logger.warning(
                        f"Subscription {sub.name} has embedding_enabled "
                        f"but no reference_embedding"
                    )
                    await publish_cb(sub, envelope)
                    continue

                score = score_similarity(envelope, ref)
                envelope["relevance_score"] = score
                platform = envelope.get("source", "")
                threshold = sub.similarity_threshold_for(platform)
                if passes_threshold(score, threshold):
                    await publish_cb(sub, envelope)


class EmbeddingBatchError(RuntimeError):
    """raised when a Layer-2 embedding call fails; carries the batch for dumps"""

    def __init__(self, message: str, batch: list[tuple[dict, list[LoadedSubscription]]]):
        super().__init__(message)
        self.batch = batch
