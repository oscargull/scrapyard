#!/usr/bin/env python3
"""central pipeline: the agnostic processing loop (approach b)

workers (Twitter, Reddit, Telegram, 4chan) feed normalized envelopes into an
asyncio.Queue. this pipeline pulls batches, delegates the two-layer gate to
``Filterer``, and publishes matched envelopes to their Valkey streams

the pipeline is a wiring layer ("the glue"): collect batch -> filter ->
publish. matching logic lives in ``pipeline/filterer.py``
so it can be tested independently of the broker and DB
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from typing import Optional

from settings import settings
from db import Database
from filtering.embeddings_client import EmbeddingsClient
from models.subscription import SubscriptionRegistry, LoadedSubscription
from pipeline.broker import Broker
from pipeline.dedup import Deduper
from pipeline.filterer import Filterer

logger = logging.getLogger(__name__)

FAILED_EMBEDDINGS_LOG = os.environ.get(
    "SCRAPYARD_FAILED_EMBEDDINGS", "debug/failed_embeddings.jsonl"
)


def _dump_failed_embeddings(items: list[tuple[dict, list]], error: str) -> None:
    """persist failed embedding batch contents to a JSONL file for debugging"""
    os.makedirs(os.path.dirname(FAILED_EMBEDDINGS_LOG), exist_ok=True)
    with open(FAILED_EMBEDDINGS_LOG, "a") as f:
        for envelope, subs in items:
            entry = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "error": error,
                "source": envelope.get("source"),
                "author": envelope.get("author"),
                "content": envelope.get("content"),
                "content_length": len(envelope.get("content", "")),
                "url": envelope.get("url"),
                "subscriptions": [s.name for s in subs],
            }
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")


class Pipeline:
    """long-running pipeline that consumes envelopes from a queue

    the queue is the integration point for all platform workers. each worker
    normalizes its raw objects into envelopes and puts them on this queue;
    the pipeline filters centrally and publishes matches
    """

    def __init__(
        self,
        queue: asyncio.Queue,
        registry: SubscriptionRegistry,
        broker: Optional[Broker] = None,
        embeddings_client: Optional[EmbeddingsClient] = None,
        db: Optional[Database] = None,
        batch_size: Optional[int] = None,
    ):
        self._queue = queue
        self._registry = registry
        self._broker = broker or Broker()
        self._db = db or Database()
        self._batch_size = batch_size or settings.embeddings.batch_size
        self._filterer = Filterer(registry, embeddings_client or EmbeddingsClient())
        self._deduper = Deduper()
        self._running = False

    async def run(self) -> None:
        """main loop: pull batches from queue, filter, publish"""
        self._running = True
        logger.info("Pipeline started")

        while self._running:
            try:
                batch = await self._collect_batch()
                if batch:
                    await self._process_batch(batch)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.exception(f"Pipeline error: {e}")

        logger.info("Pipeline stopped")

    async def stop(self) -> None:
        self._running = False

    async def _collect_batch(self) -> list[dict]:
        """collect up to batch_size envelopes from the queue, with timeout"""
        batch: list[dict] = []
        try:
            first = await asyncio.wait_for(self._queue.get(), timeout=5.0)
            batch.append(first)
        except asyncio.TimeoutError:
            return batch

        while len(batch) < self._batch_size:
            try:
                item = self._queue.get_nowait()
                batch.append(item)
            except asyncio.QueueEmpty:
                break
        return batch

    async def _process_batch(self, envelopes: list[dict]) -> None:
        result = await self._filterer.filter(envelopes)

        # dedup (dec-015): remove (sub, item) pairs already delivered to
        # that subscription *before* embeddings are computed, so repeated
        # scrapes of the same item never reach the costly Layer-2 batch
        published, needs_embedding = await self._deduper.filter_seen(
            result["published"], result["needs_embedding"]
        )

        # Layer-1 / ungated subscriptions publish immediately
        for sub, envelope in published:
            await self._publish(sub, envelope)

        if needs_embedding:
            try:
                await self._filterer.score_and_publish(needs_embedding, self._publish)
            except Exception as exc:
                logger.error(f"Embedding batch failed: {exc}")
                # ``EmbeddingBatchError`` carries the batch; fall back to the
                # exception args for other error shapes.
                batch = getattr(exc, "batch", needs_embedding)
                _dump_failed_embeddings(batch, str(exc))

    async def _publish(self, sub: LoadedSubscription, envelope: dict) -> None:
        try:
            await self._broker.publish_envelope(sub.channel_name, envelope)
        except Exception as e:
            logger.error(f"Publish to {sub.name} failed: {e}")
