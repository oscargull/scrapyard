#!/usr/bin/env python3
"""factory helpers for Twitter scraper construction

the primary entry point is now :func:`get_twitter_registry` which returns
the process-wide :class:`~scrapers.platforms.twitter.registry.TwitterWorkerRegistry`
-- one worker per cluster, each backed by an isolated SQLite accounts DB

the functions below are kept for backwards compatibility (CLI ``--seed``,
``cmd_status``) and ad-hoc construction where the registry isn't needed
"""

from __future__ import annotations

from settings import settings

from .twitter_pool import TwitterPool
from .twitter_worker import TwitterWorker


def build_twitter_pool(
    db_path: str | None = None,
) -> TwitterPool:
    """construct a standalone ``TwitterPool`` for a single DB

    defaults to the top-level ``accounts_db_path`` from config. for
    per-cluster pools, use the registry instead
    """
    tw = settings.twitter
    return TwitterPool(accounts_db_path=db_path or tw.accounts_db_path)


def build_twitter_worker(pool: TwitterPool | None = None) -> TwitterWorker:
    """construct a standalone ``TwitterWorker`` (no proxy)

    prefer :func:`get_twitter_registry` for production use -- it binds the
    correct proxy per cluster and reuses workers across calls
    """
    tw = settings.twitter
    if pool is None:
        pool = build_twitter_pool()
    return TwitterWorker(
        pool=pool,
        delay_min_seconds=tw.jitter_min_seconds,
        delay_max_seconds=tw.jitter_max_seconds,
    )
