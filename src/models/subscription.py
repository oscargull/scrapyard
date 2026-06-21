#!/usr/bin/env python3
"""in-memory subscription registry for the processor

loads active subscriptions from SQLite into memory at startup and on a
refresh interval (PLAN-subscriptions-config §7). the processor reads from
this registry on every item without hitting SQLite per-item

this is the only module that holds subscription state; db.py is stateless
"""

from __future__ import annotations

import asyncio
import logging
from typing import Callable, Optional

from settings import settings
from db import Database, Subscription, PlatformConfig
from filtering.keyword_filter import compile_keyword_filter

logger = logging.getLogger(__name__)


class LoadedSubscription:
    """a subscription with per-platform keyword filters pre-compiled"""

    def __init__(self, subscription: Subscription):
        self.subscription = subscription
        self.keyword_filters: dict[str, Callable[[str], bool]] = {}
        for platform, pc in subscription.per_platform_config.items():
            self.keyword_filters[platform] = compile_keyword_filter(
                {"all_of": pc.all_of, "any_of": pc.any_of, "none_of": pc.none_of}
            )
        self._fallback_filter = compile_keyword_filter(
            {
                "all_of": subscription.scope_all_of,
                "any_of": subscription.scope_any_of,
                "none_of": subscription.scope_none_of,
            }
        )

    def keyword_filter(self, source: str) -> Callable[[str], bool]:
        return self.keyword_filters.get(source, self._fallback_filter)

    def platform_config(self, platform: str) -> Optional[PlatformConfig]:
        return self.subscription.per_platform_config.get(platform)

    def similarity_threshold_for(self, platform: str) -> float:
        """resolve threshold: platform > subscription > global default"""
        pc = self.platform_config(platform)
        if pc and pc.similarity_threshold is not None:
            return pc.similarity_threshold
        if self.subscription.similarity_threshold is not None:
            return self.subscription.similarity_threshold
        return settings.embeddings.default_similarity_threshold

    @property
    def name(self) -> str:
        return self.subscription.name

    @property
    def channel_name(self) -> str:
        return self.subscription.channel_name or self.subscription.name

    @property
    def sources(self) -> list[str]:
        return self.subscription.sources

    @property
    def gated(self) -> bool:
        return self.subscription.gated

    @property
    def embedding_enabled(self) -> bool:
        return self.subscription.embedding_enabled

    @property
    def reference_embedding(self) -> Optional[list[float]]:
        return self.subscription.reference_embedding


class SubscriptionRegistry:
    """holds subscriptions in memory, refreshes from SQLite periodically"""

    def __init__(self, db: Optional[Database] = None, refresh_interval: int = 60):
        self._db = db or Database()
        self._refresh_interval = refresh_interval
        self._subscriptions: list[LoadedSubscription] = []
        self._refresh_task: Optional[asyncio.Task] = None

    @property
    def subscriptions(self) -> list[LoadedSubscription]:
        return self._subscriptions

    def for_source(self, source: str) -> list[LoadedSubscription]:
        """return subscriptions eligible for a given source (cheap pre-check)"""
        return [s for s in self._subscriptions if source in s.sources]

    async def load(self) -> None:
        """load all subscriptions from SQLite into memory"""
        subs = self._db.list_active_subscriptions()
        self._subscriptions = [LoadedSubscription(s) for s in subs]
        logger.info(f"Loaded {len(self._subscriptions)} subscriptions from SQLite")

    async def start_refresh_loop(self) -> None:
        """background task that periodically reloads from SQLite

        simple polling for now (PLAN-subscriptions-config §7 open item)
        """
        self._refresh_task = asyncio.create_task(self._refresh_loop())

    async def _refresh_loop(self) -> None:
        while True:
            await asyncio.sleep(self._refresh_interval)
            try:
                await self.load()
            except Exception as e:
                logger.warning(f"Subscription registry refresh failed: {e}")

    async def stop(self) -> None:
        if self._refresh_task:
            self._refresh_task.cancel()
            try:
                await self._refresh_task
            except asyncio.CancelledError:
                pass
