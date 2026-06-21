#!/usr/bin/env python3
"""Test embeddings against real content from failed_embeddings.jsonl.

Run:  uv run python -m tests.test_embeddings

Loads failed entries from debug/failed_embeddings.jsonl, tests each one
against the llama.cpp endpoint (with the client's truncation applied),
and reports which ones pass/fail.
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

from filtering.embeddings_client import EmbeddingsClient

FAILED_LOG = Path("debug/failed_embeddings.jsonl")


async def test_failed_embeddings():
    if not FAILED_LOG.exists():
        print("No failed_embeddings.jsonl found — nothing to test")
        return

    with open(FAILED_LOG) as f:
        entries = [json.loads(line) for line in f if line.strip()]

    print(f"Testing {len(entries)} failed embeddings (with truncation):\n")

    client = EmbeddingsClient()
    passed = 0
    failed = 0

    for entry in entries:
        content = entry["content"]
        author = entry["author"]
        orig_len = entry["content_length"]

        try:
            vector = await client.embed_single(content)
            dims = len(vector)
            truncated = " (truncated)" if orig_len > client.max_chars else ""
            print(f"  PASS  len={orig_len:>5d}{truncated}  dims={dims}  author={author}")
            passed += 1
        except Exception as e:
            print(f"  FAIL  len={orig_len:>5d}  author={author}  error={e}")
            failed += 1

    await client.aclose()

    print(f"\nResults: {passed} passed, {failed} failed")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(test_failed_embeddings())
