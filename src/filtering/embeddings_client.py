#!/usr/bin/env python3
"""embedding client for llama.cpp's OpenAI-compatible /v1/embeddings endpoint

two distinct uses (PLAN-embeddings-and-valkey-channels §1.2):
  - reference embeddings: one per subscription, computed at sync time, persisted
  - item embeddings: continuous, batched (batch_size from config), in the processor

both call embed_batch(); the difference is trigger frequency and whether the
result is cached/persisted vs computed per-item

backed by the ``openai`` library against an OpenAI-compatible endpoint. the
library handles connection pooling, retries, and response sorting natively;
this client adds two thin wrappers the library does not provide:
  - ``max_chars`` truncation (llama.cpp context-window guard), and
  - sub-batching within ``embed_batch`` for a configurable batch size
"""

from __future__ import annotations

import logging
from typing import Optional

from openai import AsyncOpenAI

from settings import settings

logger = logging.getLogger(__name__)


def _endpoint_to_base_url(endpoint: str) -> str:
    """normalize an embeddings endpoint into a base_url for the openai library

    the openai client appends ``/embeddings`` to ``base_url`` automatically.
    the config ``endpoint`` field historically holds the full endpoint path (the
    old httpx client POSTed directly to it), so we strip a trailing
    ``/embeddings`` to avoid the doubled path ``/v1/embeddings/embeddings``
    """
    if endpoint.endswith("/embeddings"):
        return endpoint[: -len("/embeddings")]
    return endpoint


class EmbeddingsClient:
    """async client for the llama.cpp embeddings endpoint"""

    def __init__(
        self,
        endpoint: Optional[str] = None,
        model: Optional[str] = None,
        batch_size: Optional[int] = None,
        max_chars: int = 2000,
        api_key: str = "not-needed",
    ):
        self.endpoint = endpoint or settings.embeddings.endpoint
        self.model = model or settings.embeddings.model
        self.batch_size = batch_size or settings.embeddings.batch_size
        self.max_chars = max_chars
        self._client = AsyncOpenAI(base_url=_endpoint_to_base_url(self.endpoint), api_key=api_key)

    async def embed_batch(self, texts: list[str]) -> list[list[float]]:
        """embed a batch of texts, returns vectors in the same order as input

        splits into sub-batches of self.batch_size if the input exceeds it.
        raises on endpoint error after the library's built-in retries exhaust
        """
        if not texts:
            return []

        # truncate each text to max_chars to avoid exceeding llama.cpp's
        # context window (long tweets >3000 chars cause 500s otherwise)
        texts = [t[: self.max_chars] if len(t) > self.max_chars else t for t in texts]

        results: list[list[float]] = []
        for i in range(0, len(texts), self.batch_size):
            chunk = texts[i : i + self.batch_size]
            vectors = await self._embed_chunk(chunk)
            results.extend(vectors)
        return results

    async def embed_single(self, text: str) -> list[float]:
        """embed a single text (reference embedding use case)"""
        batch = await self.embed_batch([text])
        return batch[0]

    async def _embed_chunk(self, texts: list[str]) -> list[list[float]]:
        """call the endpoint via the openai library (OpenAI-compatible shape)

        the library sorts responses by index in its typed response, so the
        returned vectors are guaranteed to align with the input order
        """
        response = await self._client.embeddings.create(model=self.model, input=texts)
        return [d.embedding for d in sorted(response.data, key=lambda x: x.index)]

    async def aclose(self):
        await self._client.close()
