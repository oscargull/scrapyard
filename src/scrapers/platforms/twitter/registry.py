#!/usr/bin/env python3
"""in-memory registry of per-cluster Twitter workers

built once at startup from ``settings.twitter.clusters``: each cluster
gets its own ``TwitterPool`` (backed by a dedicated SQLite DB for real
account isolation) and ``TwitterWorker`` (bound to that pool + the
cluster's proxy). the orchestrator and CLI share this registry so there's
one set of workers per process

this is config-derived state, not runtime-mutable state like the
subscription registry. if clusters change at runtime, call ``reload``
which re-reads config and rebuilds the registry in-place
"""

from __future__ import annotations

import logging

from settings import settings
from .twitter_pool import TwitterPool
from .twitter_worker import TwitterWorker

logger = logging.getLogger(__name__)


class TwitterWorkerRegistry:
    """owns one ``TwitterWorker`` per cluster, keyed by cluster name"""

    def __init__(self) -> None:
        self._workers: dict[str, TwitterWorker] = {}
        self._build()

    def _build(self) -> None:
        """construct workers from current settings"""
        tw = settings.twitter
        self._workers.clear()
        for name, cluster in tw.clusters.items():
            db_path = cluster.accounts_db_path or tw.accounts_db_path
            proxy = settings.resolve_proxy(cluster.proxy)
            pool = TwitterPool(accounts_db_path=db_path)
            worker = TwitterWorker(
                pool=pool,
                proxy=proxy,
                delay_min_seconds=tw.jitter_min_seconds,
                delay_max_seconds=tw.jitter_max_seconds,
            )
            self._workers[name] = worker
        logger.info(f"TwitterWorkerRegistry built {len(self._workers)} cluster workers")

    def get(self, cluster_name: str) -> TwitterWorker | None:
        """return the worker for ``cluster_name``, or None if unknown"""
        return self._workers.get(cluster_name)

    def get_or_default(self, cluster_name: str) -> TwitterWorker | None:
        """return the worker for ``cluster_name``, falling back to 'default'"""
        return self._workers.get(cluster_name) or self._workers.get("default")

    def resolve_theme(self, theme: str) -> TwitterWorker | None:
        """return the worker for the cluster assigned to ``theme``"""
        for cluster_name, cluster in settings.twitter.clusters.items():
            if theme in cluster.assigned_themes:
                return self._workers.get(cluster_name)
        return self._workers.get("default")

    @property
    def workers(self) -> dict[str, TwitterWorker]:
        return dict(self._workers)

    async def status(self) -> dict[str, list[dict]]:
        """per-cluster account status from each worker's pool"""
        result: dict[str, list[dict]] = {}
        for name, worker in self._workers.items():
            result[name] = await worker.pool.status()
        return result

    def reload(self) -> None:
        """re-read config and rebuild all workers in-place

        DB files persist on disk, so account state (logins, cooldowns,
        locks) survives across reloads. only the in-memory worker objects
        are recreated
        """
        self._build()


# Module-level singleton, lazily initialized.
_registry: TwitterWorkerRegistry | None = None


def get_twitter_registry() -> TwitterWorkerRegistry:
    """Return the process-wide ``TwitterWorkerRegistry`` singleton."""
    global _registry
    if _registry is None:
        _registry = TwitterWorkerRegistry()
    return _registry
