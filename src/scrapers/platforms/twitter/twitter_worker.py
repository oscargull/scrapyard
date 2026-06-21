#!/usr/bin/env python3
"""stateless worker that executes twscrape search calls

given a query + cluster (ultimately provided by routing, derived from a
subscription), runs twscrape search and yields raw Tweet objects. owns query
delay/staggering (dec-014) -- the ONLY timing logic that lives here. does
not normalize, filter, score, or interpret results (PLAN §3)
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import AsyncIterator

from twscrape import API
from twscrape.models import Tweet

from filtering.query_builders import build_twitter_query
from .twitter_pool import TwitterPool


class TwitterWorker:
    """wraps twscrape API calls with cluster-aware account acquisition

    stateless across calls -- can be instantiated per task/query or reused.
    holds a reference to the (singleton) TwitterPool and a twscrape API
    bound to that pool
    """

    def __init__(
        self,
        pool: TwitterPool,
        proxy: str | None = None,
        delay_min_seconds: int = 5,
        delay_max_seconds: int = 90,
    ):
        self.pool = pool
        self._delay_min = delay_min_seconds
        self._delay_max = delay_max_seconds
        self._api = API(pool=pool, proxy=proxy)

    async def search(
        self,
        query: str,
        cluster: str = "",
        limit: int = 50,
        delay: bool = True,
        scope: dict | None = None,
    ) -> AsyncIterator[Tweet]:
        """search X and yield raw twscrape Tweet objects

        account selection, locking, and rate-limit/cooldown detection are
        handled by twscrape internally via its own queue mechanism against
        this worker's pool. because each pool is a dedicated SQLite DB per
        cluster (registry-built), searches only see the accounts in that
        cluster -- isolation is at the DB level, not in the query path

        ``cluster`` is retained for interface alignment but is not used
        for account selection (that's baked into the pool). delay is
        applied before the call when ``delay`` is True (dec-014)

        if ``scope`` is provided (a subscription's all_of/any_of/none_of),
        the query is built via query_builders to push the boolean scope
        into X's own search syntax (pre-fetch filtering). if ``query`` is
        also provided, they're combined. if only scope is given, the scope
        becomes the query
        """
        if scope:
            built = build_twitter_query(scope)
            effective_query = f"{query} {built}".strip() if query else built
        else:
            effective_query = query

        if delay:
            await self._apply_delay(cluster)

        async for tweet in self._api.search(effective_query, limit=limit):
            yield tweet

    async def stream(self, query: str, cluster: str, limit: int = -1):
        """continuous-search variant -- same pattern as search()

        currently delegates to search() with a high limit. a true streaming
        implementation (repeated polling with since_id) is a future concern
        once routing drives cadence; this stub keeps the interface aligned
        with PLAN §3.2
        """
        async for tweet in self.search(query, cluster, limit=limit):
            yield tweet

    async def _apply_delay(self, cluster: str) -> None:
        """random pre-call delay to stagger simultaneous cluster queries

        only meaningful when multiple accounts in the same cluster run the
        same/similar query; we don't track per-account concurrency here, so
        the delay is applied uniformly -- cheap insurance (PLAN §3.3)
        """
        delay = random.uniform(self._delay_min, self._delay_max)
        await asyncio.sleep(delay)
