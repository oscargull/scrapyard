#!/usr/bin/env python3
"""per-(subscription, item) deduplication via Valkey SET NX EX (dec-015)

each platform's normalize_<platform>() populates ``envelope["dedup_key"]``
with that platform's natural stable identifier (tweet id, permalink,
composite key, etc.). the processor runs ``filter_seen()`` after the
keyword gate but before embeddings are computed, so repeated scrapes of
the same item never reach the (costly) embedding batch

keys are scoped per subscription, not globally: an item that matches
multiple subscriptions is delivered once to *each* matching stream
(see dec-008), independent of what other subscriptions already claimed
"""

from __future__ import annotations

import logging
from typing import Optional

import redis.asyncio as redis

from settings import settings
from models.subscription import LoadedSubscription

logger = logging.getLogger(__name__)


class Deduper:
    """marks and filters (subscription, item) pairs via Valkey SET NX EX"""

    def __init__(
        self,
        host: Optional[str] = None,
        port: Optional[int] = None,
        db: Optional[int] = None,
        ttl_seconds: Optional[int] = None,
    ):
        self._host = host or settings.valkey.host
        self._port = port or settings.valkey.port
        self._db = db or settings.valkey.db
        self._ttl = ttl_seconds if ttl_seconds is not None else settings.dedup.ttl_seconds
        self._client: Optional[redis.Redis] = None

    async def _get_client(self) -> redis.Redis:
        if self._client is None:
            self._client = redis.Redis(
                host=self._host, port=self._port, db=self._db, decode_responses=True
            )
        return self._client

    def _key(self, sub_name: str, dedup_key: str) -> str:
        return f"dedup:{sub_name}:{dedup_key}"

    async def filter_seen(
        self,
        published: list[tuple[LoadedSubscription, dict]],
        needs_embedding: list[tuple[dict, list[LoadedSubscription]]],
    ) -> tuple[list[tuple[LoadedSubscription, dict]], list[tuple[dict, list[LoadedSubscription]]]]:
        """remove (sub, item) pairs already delivered to that subscription

        new pairs are marked atomically via a pipelined batch of
        ``SET key 1 NX EX <ttl>`` commands (one Valkey round-trip).

        for ``needs_embedding``, subscription lists are trimmed to only
        the subs that haven't seen the item yet; entries whose entire
        sub-list was already seen are dropped so no embedding is computed.

        returns ``(published, needs_embedding)`` with duplicates removed
        """
        if self._ttl <= 0:
            return published, needs_embedding

        client = await self._get_client()

        # Build a flat list of keys to check, remembering for each key
        # which output path it belongs to and where to write back the result.
        # Each check record is (path, list_index, sub_index_or_None).
        checks: list[tuple[str, int, Optional[int]]] = []
        keys: list[str] = []

        for i, (sub, env) in enumerate(published):
            dk = env.get("dedup_key", "")
            if not dk:
                logger.warning(
                    "Envelope missing dedup_key (source=%s, url=%s); "
                    "skipping dedup for this item",
                    env.get("source"),
                    env.get("url"),
                )
                continue
            checks.append(("pub", i, None))
            keys.append(self._key(sub.name, dk))

        for i, (env, subs) in enumerate(needs_embedding):
            dk = env.get("dedup_key", "")
            if not dk:
                logger.warning(
                    "Envelope missing dedup_key (source=%s, url=%s); "
                    "skipping dedup for this item",
                    env.get("source"),
                    env.get("url"),
                )
                continue
            for s_idx, sub in enumerate(subs):
                checks.append(("emb", i, s_idx))
                keys.append(self._key(sub.name, dk))

        if not keys:
            return published, needs_embedding

        pipe = client.pipeline()
        for key in keys:
            pipe.set(key, "1", nx=True, ex=self._ttl)
        results = await pipe.execute()

        # results[k] is True if the key was newly set (new), None if it
        # already existed (duplicate).
        pub_keep: set[int] = set()
        emb_keep: dict[int, list[int]] = {}  # emb_idx -> surviving sub indices

        for k, result in enumerate(results):
            path, list_idx, sub_idx = checks[k]
            if result is None:  # NX failed = already seen
                continue
            if path == "pub":
                pub_keep.add(list_idx)
            else:
                emb_keep.setdefault(list_idx, []).append(sub_idx)

        # Rebuild published: keep newly-seen pairs plus any we skipped
        # (missing dedup_key) — those pass through unfiltered by design.
        filtered_published = [
            published[i] for i in range(len(published))
            if i in pub_keep or not published[i][1].get("dedup_key")
        ]

        # Rebuild needs_embedding: trim sub-lists to surviving subs, drop
        # entries with no surviving subs, pass through missing-dedup_key ones.
        filtered_needs: list[tuple[dict, list[LoadedSubscription]]] = []
        for i, (env, subs) in enumerate(needs_embedding):
            if not env.get("dedup_key"):
                filtered_needs.append((env, subs))
                continue
            surviving_indices = emb_keep.get(i)
            if not surviving_indices:
                continue  # every matching sub already saw this item
            surviving_subs = [subs[j] for j in surviving_indices]
            filtered_needs.append((env, surviving_subs))

        return filtered_published, filtered_needs
