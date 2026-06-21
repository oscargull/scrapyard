#!/usr/bin/env python3
"""
Example consumer for Scrapyard's Valkey streams.

Demonstrates three consumption patterns an external program (Polybot,
dataset_creator, or just you testing) might use. Run standalone against a
live Valkey instance + at least one populated stream.

    uv run python -m tests.example_consumer

Three patterns:

1. on_demand_query()      -- read what's already in a stream right now
2. simple_subscribe()      -- live watch, no resumability (XREAD)
3. resumable_subscribe()    -- resumable across restarts (consumer group)
"""

from __future__ import annotations

import asyncio
import json
import sys

import redis.asyncio as redis

from settings import settings

VALKEY_HOST = settings.valkey.host
VALKEY_PORT = settings.valkey.port


def resolve_stream(subscription_name: str) -> str:
    """Build the stream key from config's stream_prefix."""
    return f"{settings.valkey.stream_prefix}:sub:{subscription_name}"


async def on_demand_query(client: redis.Redis, stream_key: str, count: int = 20):
    """Pattern 1: on-demand retrieval of the most recent N entries."""
    print(f"\n--- on-demand query: last {count} from {stream_key} ---")
    entries = await client.xrevrange(stream_key, count=count)
    results = []
    for entry_id, fields in entries:
        envelope = json.loads(fields["data"])
        results.append(envelope)
        print(f"  [{entry_id}] {envelope.get('source')}: {envelope.get('content', '')[:80]!r}")
    return results


async def simple_subscribe(client: redis.Redis, stream_key: str, max_reads: int = 5):
    """Pattern 2: live subscription, no resumability across restarts."""
    print(f"\n--- simple subscribe (no group): {stream_key} ---")
    last_id = "$"
    reads = 0
    while reads < max_reads:
        response = await client.xread({stream_key: last_id}, count=10, block=5000)
        if not response:
            print("  (no new entries in this window)")
            reads += 1
            continue
        for _, entries in response:
            for entry_id, fields in entries:
                envelope = json.loads(fields["data"])
                print(f"  [{entry_id}] {envelope.get('source')}: {envelope.get('content', '')[:80]!r}")
                last_id = entry_id
        reads += 1


async def resumable_subscribe(
    client: redis.Redis,
    stream_key: str,
    group_name: str = "example_consumer_group",
    consumer_name: str = "example-1",
    max_reads: int = 5,
):
    """Pattern 3: resumable, ack-based subscription via a consumer group.

    This is what Polybot / dataset_creator should actually use.
    """
    print(f"\n--- resumable subscribe (group={group_name!r}): {stream_key} ---")
    try:
        await client.xgroup_create(stream_key, group_name, id="0", mkstream=True)
        print(f"  created group {group_name!r}")
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise
        print(f"  group {group_name!r} already exists, continuing")

    reads = 0
    while reads < max_reads:
        response = await client.xreadgroup(
            group_name, consumer_name, {stream_key: ">"}, count=10, block=5000
        )
        if not response:
            print("  (no new entries in this window)")
            reads += 1
            continue
        for _, entries in response:
            for entry_id, fields in entries:
                envelope = json.loads(fields["data"])
                try:
                    score = envelope.get("relevance_score")
                    score_str = f" score={score:.3f}" if score is not None else ""
                    print(
                        f"  [{entry_id}] processing {envelope.get('source')}: "
                        f"{envelope.get('content', '')[:80]!r}{score_str}"
                    )
                finally:
                    await client.xack(stream_key, group_name, entry_id)
        reads += 1


async def main():
    """Demo: pick a subscription name from argv, or default to ukraine_war_signal."""
    subscription_name = sys.argv[1] if len(sys.argv) > 1 else "ukraine_war_signal"
    stream_key = resolve_stream(subscription_name)

    client = redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, decode_responses=True)
    try:
        await on_demand_query(client, stream_key)
        await simple_subscribe(client, stream_key, max_reads=3)
        await resumable_subscribe(client, stream_key, max_reads=3)
    finally:
        await client.aclose()


if __name__ == "__main__":
    asyncio.run(main())
