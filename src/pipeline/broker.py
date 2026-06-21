#!/usr/bin/env python3
"""Valkey/Redis stream broker for Scrapyard (dec-001, dec-002)

publishes normalized+filtered envelopes to per-subscription Valkey streams.
consumers read via consumer groups for resumability. stream naming:
    <prefix>:<subscription_name>   -- gated or ungated output
    <prefix>:raw:<source>          -- ungated firehose (rare)

redis-py works against Valkey unchanged (dec-002)
"""

from __future__ import annotations

import json
import logging
from typing import Optional

import redis.asyncio as redis

from settings import settings

logger = logging.getLogger(__name__)

DEFAULT_MAXLEN = 10_000


class Broker:
    """async Valkey stream publisher

    one instance per process. the processor calls publish_envelope() after
    filtering; consumers use the read helpers or their own redis-py client
    """

    def __init__(
        self,
        host: Optional[str] = None,
        port: Optional[int] = None,
        db: Optional[int] = None,
        stream_prefix: Optional[str] = None,
        maxlen: int = DEFAULT_MAXLEN,
    ):
        self._host = host or settings.valkey.host
        self._port = port or settings.valkey.port
        self._db = db or settings.valkey.db
        self._prefix = stream_prefix or settings.valkey.stream_prefix
        self._maxlen = maxlen
        self._client: Optional[redis.Redis] = None

    async def _get_client(self) -> redis.Redis:
        if self._client is None:
            self._client = redis.Redis(
                host=self._host, port=self._port, db=self._db, decode_responses=True
            )
        return self._client

    def stream_key(self, subscription_name: str) -> str:
        return f"{self._prefix}:{subscription_name}"

    def raw_stream_key(self, source: str) -> str:
        return f"{self._prefix}:raw:{source}"

    async def publish_envelope(
        self, subscription_name: str, envelope: dict, maxlen: Optional[int] = None
    ) -> str:
        """publish an envelope to a subscription's stream, returns entry ID"""
        client = await self._get_client()
        stream_key = self.stream_key(subscription_name)
        ml = maxlen if maxlen is not None else self._maxlen
        entry_id = await client.xadd(
            stream_key,
            {"data": json.dumps(envelope, default=str, ensure_ascii=False)},
            maxlen=ml,
            approximate=True,
        )
        return entry_id

    async def publish_raw(self, source: str, envelope: dict) -> str:
        """publish to a source's raw firehose stream (gated=false subs)"""
        client = await self._get_client()
        stream_key = self.raw_stream_key(source)
        return await client.xadd(
            stream_key,
            {"data": json.dumps(envelope, default=str, ensure_ascii=False)},
            maxlen=self._maxlen,
            approximate=True,
        )


    # -- consumer helpers -------------------------------------------------

    async def ensure_consumer_group(
        self, subscription_name: str, group_name: str
    ) -> None:
        """create a consumer group if it doesn't exist (idempotent)"""
        client = await self._get_client()
        stream_key = self.stream_key(subscription_name)
        try:
            await client.xgroup_create(stream_key, group_name, id="0", mkstream=True)
            logger.info(f"Created consumer group {group_name!r} on {stream_key}")
        except redis.ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise

    async def read_group(
        self,
        subscription_name: str,
        group_name: str,
        consumer_name: str,
        count: int = 10,
        block_ms: int = 5000,
    ) -> list[tuple[str, dict]]:
        """read from a consumer group, returns [(entry_id, envelope_dict), ...]

        caller must ack after processing via ack()
        """
        client = await self._get_client()
        stream_key = self.stream_key(subscription_name)
        response = await client.xreadgroup(
            group_name, consumer_name, {stream_key: ">"}, count=count, block=block_ms
        )
        results: list[tuple[str, dict]] = []
        for _, entries in response:
            for entry_id, fields in entries:
                envelope = json.loads(fields["data"])
                results.append((entry_id, envelope))
        return results

    async def ack(self, subscription_name: str, group_name: str, entry_id: str) -> None:
        client = await self._get_client()
        stream_key = self.stream_key(subscription_name)
        await client.xack(stream_key, group_name, entry_id)

    async def ping(self) -> bool:
        client = await self._get_client()
        return await client.ping()

    async def aclose(self):
        if self._client:
            await self._client.aclose()
            self._client = None
