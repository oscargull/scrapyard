#!/usr/bin/env python3
"""subscription execution lifecycle: registry refresh, reconcile, dispatch."""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, AsyncIterator, Callable

from settings import settings, themes as theme_registry
from models.subscription import SubscriptionRegistry, LoadedSubscription

if TYPE_CHECKING:
    from pipeline.broker import Broker
    from pipeline.pipeline import Pipeline

logger = logging.getLogger(__name__)


class Orchestrator:
    def __init__(
        self,
        queue: asyncio.Queue,
        broker: Broker,
        registry: SubscriptionRegistry,
        processor: Pipeline,
    ) -> None:
        self._queue = queue
        self._broker = broker
        self._registry = registry
        self._processor = processor
        self._themes = theme_registry
        self._tasks: dict[tuple[str, str], asyncio.Task] = {}
        self._reconcile_task: asyncio.Task | None = None
        self._processor_task: asyncio.Task | None = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        await self._registry.load()
        await self._registry.start_refresh_loop()
        self._reconcile_task = asyncio.create_task(self._reconcile_loop())
        self._processor_task = asyncio.create_task(self._processor.run())
        logger.info("Orchestrator started")

    async def run(self) -> None:
        if self._processor_task is None:
            raise RuntimeError("start() must be called before run()")
        try:
            await self._processor_task
        except asyncio.CancelledError:
            pass

    async def stop(self) -> None:
        await self._processor.stop()
        if self._reconcile_task:
            self._reconcile_task.cancel()
            await self._safe_wait(self._reconcile_task)
            self._reconcile_task = None
        if self._processor_task:
            self._processor_task.cancel()
            await self._safe_wait(self._processor_task)
            self._processor_task = None
        for name, task in list(self._tasks.items()):
            task.cancel()
            await self._safe_wait(task)
        self._tasks.clear()
        await self._registry.stop()
        logger.info("Orchestrator stopped")

    async def active_task_count(self) -> int:
        return sum(1 for task in self._tasks.values() if not task.done())

    # ------------------------------------------------------------------
    # Reconcile
    # ------------------------------------------------------------------

    async def _reconcile_loop(self) -> None:
        interval = settings.scheduler.refresh_interval_seconds
        while True:
            try:
                await self._reconcile()
            except asyncio.CancelledError:
                return
            except Exception as exc:
                logger.error(f"Reconcile failed: {exc}")
            await asyncio.sleep(interval)

    async def _reconcile(self) -> None:
        current = set(self._tasks.keys())
        grouped = self._grouped_subs()
        active = set(grouped.keys())

        to_cancel = current - active
        to_spawn = active - current

        for key in to_cancel:
            task = self._tasks.pop(key, None)
            if task:
                task.cancel()
                await self._safe_wait(task)

        for key in to_spawn:
            theme, platform = key
            self._tasks[key] = asyncio.create_task(
                self._run_theme_platform(theme, platform)
            )

        if to_cancel or to_spawn:
            logger.info(
                f"Reconcile: {len(to_cancel)} cancelled, {len(to_spawn)} spawned, "
                f"{len(current & active)} unchanged"
            )

    # ------------------------------------------------------------------
    # Per-(theme, platform) composite task
    # ------------------------------------------------------------------

    def _grouped_subs(self) -> dict[tuple[str, str], list[LoadedSubscription]]:
        groups: dict[tuple[str, str], list[LoadedSubscription]] = {}
        for sub in self._registry.subscriptions:
            theme = sub.subscription.theme or "default"
            for platform in sub.sources:
                groups.setdefault((theme, platform), []).append(sub)
        return groups

    @staticmethod
    def _merge_scope(subs: list[LoadedSubscription], platform: str) -> dict:
        all_of: set[str] = set()
        any_of: set[str] = set()
        none_of_sets: list[set[str]] = []

        for sub in subs:
            pc = sub.subscription.per_platform_config.get(platform)
            if pc is not None:
                all_of.update(pc.all_of)
                any_of.update(pc.any_of)
                none_of_sets.append(set(pc.none_of))
            else:
                all_of.update(sub.subscription.scope_all_of)
                any_of.update(sub.subscription.scope_any_of)
                none_of_sets.append(set(sub.subscription.scope_none_of))

        none_of = set.intersection(*none_of_sets) if none_of_sets else set()
        return {
            "all_of": sorted(all_of),
            "any_of": sorted(any_of),
            "none_of": sorted(none_of),
        }

    def _resolve_interval(self, theme: str, platform: str) -> int:
        subs = self._grouped_subs().get((theme, platform), [])
        for sub in subs:
            pc = sub.subscription.per_platform_config.get(platform)
            if pc and pc.interval_seconds:
                return max(pc.interval_seconds, settings.scheduler.min_interval_seconds)
            if sub.subscription.interval_seconds:
                return max(sub.subscription.interval_seconds, settings.scheduler.min_interval_seconds)

        theme_cfg = self._themes.get(theme)
        if theme_cfg:
            pov = theme_cfg.platform_scopes.get(platform)
            if pov and pov.interval_seconds:
                return max(pov.interval_seconds, settings.scheduler.min_interval_seconds)
        return max(
            settings.scheduler.default_interval_seconds,
            settings.scheduler.min_interval_seconds,
        )

    async def _run_theme_platform(self, theme: str, platform: str) -> None:
        while True:
            try:
                interval = self._resolve_interval(theme, platform)
                await self._search_and_enqueue_group(theme, platform)
            except asyncio.CancelledError:
                return
            except Exception as exc:
                logger.error(f"[{theme}/{platform}] search failed: {exc}")
            await asyncio.sleep(interval)

    async def _search_and_enqueue_group(self, theme: str, platform: str) -> None:
        grouped = self._grouped_subs()
        subs = grouped.get((theme, platform), [])
        if not subs:
            return

        scope = self._merge_scope(subs, platform)
        sub_names = [s.name for s in subs]

        handler = PLATFORM_HANDLERS.get(platform)
        if handler is None:
            logger.warning(f"[{theme}/{platform}] platform not yet implemented")
            return

        async for envelope in handler(self, theme, scope, sub_names):
            await self._queue.put(envelope)

    # ------------------------------------------------------------------
    # Platform search handlers
    #
    # Each yields normalized envelopes. Normalization lives here (close to
    # the platform) so the dispatcher stays format-agnostic.
    # ------------------------------------------------------------------

    async def _search_twitter(
        self, theme: str, scope: dict, sub_names: list[str]
    ) -> AsyncIterator[dict]:
        from models.envelope import normalize_twitter
        from scrapers.platforms.twitter.registry import get_twitter_registry

        worker = get_twitter_registry().resolve_theme(theme)
        if worker is None:
            logger.warning(f"[{theme}/twitter] no worker, skipping")
            return

        logger.info(f"[{theme}/twitter] searching for {len(sub_names)} subs")
        count = 0
        async for tweet in worker.search("", cluster=theme, limit=20, scope=scope):
            yield normalize_twitter(tweet)
            count += 1
        logger.info(f"[{theme}/twitter] enqueued {count} envelopes")

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    async def _safe_wait(task: asyncio.Task) -> None:
        try:
            await task
        except asyncio.CancelledError:
            pass


PLATFORM_HANDLERS: dict[str, Callable[..., AsyncIterator[dict]]] = {
    "twitter": Orchestrator._search_twitter,
}
