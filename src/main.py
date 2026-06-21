#!/usr/bin/env python3
"""Scrapyard orchestrator entrypoint

usage:
    uv run python main.py                               # get status 
    uv run python main.py --search QUERY                # one-time search
    uv run python main.py --seed                        # import accounts from sessions.jsonl
    uv run python main.py subscriptions sync            # sync subscriptions.toml → sqlite DB
    uv run python main.py subscriptions sync            # sync subscriptions.toml → sqlite DB
    uv run python main.py run                           # start processor + ingest loop
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys

from settings import settings

logger = logging.getLogger(__name__)


async def cmd_status() -> int:
    """print cluster config + account status + subscription count"""
    tw = settings.twitter
    print(f"Twitter: enabled={tw.enabled}")
    print(f"Clusters ({len(tw.clusters)}):")
    for name, cluster in tw.clusters.items():
        proxy = settings.resolve_proxy(cluster.proxy)
        print(
            f"  {name}: {len(cluster.accounts)} accounts, "
            f"proxy={cluster.proxy} ({proxy or 'direct'})"
        )
        print(f"    db={cluster.accounts_db_path or tw.accounts_db_path}")

    from scrapers.platforms.twitter.registry import get_twitter_registry

    registry = get_twitter_registry()
    all_status = await registry.status()
    for cluster_name, accounts in all_status.items():
        print(f"\nAccounts in {cluster_name} ({len(accounts)}):")
        for a in accounts:
            print(f"  {a['username']}: active={a['active']}")

    # Subscription registry summary
    from db import Database

    try:
        db = Database()
        subs = db.list_active_subscriptions()
        print(f"\nSubscriptions ({len(subs)}):")
        for s in subs:
            gate = "gated" if s.gated else "ungated"
            emb = "+emb" if s.embedding_enabled else ""
            print(f"  {s.name}: {gate} {emb} → {s.channel_name or s.name}")
    except Exception as e:
        print(f"\nSubscriptions: (DB not initialized: {e})")

    # Valkey connectivity
    try:
        from pipeline.broker import Broker

        broker = Broker()
        ping = await broker.ping()
        await broker.aclose()
        print(f"\nValkey: {'connected' if ping else 'unreachable'}")
    except Exception as e:
        print(f"\nValkey: unreachable ({e})")

    return 0


async def cmd_seed() -> int:
    """import accounts from per-cluster sessions.jsonl into each cluster DB"""
    tw = settings.twitter
    any_seeded = False
    for name, cluster in tw.clusters.items():
        sessions_path = cluster.sessions_path or tw.sessions_path
        if not sessions_path:
            continue
        any_seeded = True
        from scrapers.platforms.twitter.twitter_pool import TwitterPool

        db_path = cluster.accounts_db_path or tw.accounts_db_path
        pool = TwitterPool(accounts_db_path=db_path)
        try:
            result = await pool.seed_from_sessions(sessions_path)
        except Exception as e:
            print(f"[{name}] seed failed: {e}", file=sys.stderr)
            continue
        print(f"[{name}] Added:   {result['added'] or '(none)'}")
        print(f"[{name}] Skipped: {result['skipped'] or '(none)'}")

    if not any_seeded:
        print("No sessions_path configured for any cluster", file=sys.stderr)
        return 1
    return 0


async def cmd_search(query: str, theme: str, limit: int) -> int:
    """run a search and print normalized envelopes as JSON lines"""
    from models.envelope import normalize_twitter
    from scrapers.platforms.twitter.registry import get_twitter_registry

    registry = get_twitter_registry()
    worker = registry.resolve_theme(theme)
    if worker is None:
        print(f"No worker for theme {theme!r}", file=sys.stderr)
        return 1
    count = 0
    async for tweet in worker.search(query, cluster=theme, limit=limit):
        envelope = normalize_twitter(tweet)
        print(json.dumps(envelope, default=str, ensure_ascii=False))
        count += 1
    print(f"\n[{count} tweets for theme {theme!r}]", file=sys.stderr)
    return 0


async def cmd_subscriptions_sync() -> int:
    """sync subscriptions.toml → SQLite, computing reference embeddings"""
    from db import init_db
    from utils.subscription_sync import sync_subscriptions

    init_db()
    result = await sync_subscriptions()
    print(f"Synced:              {result['synced'] or '(none)'}")
    print(f"Embeddings computed: {result['embeddings_computed'] or '(none)'}")
    return 0


async def cmd_subscriptions_enable(name: str, enabled: bool) -> int:
    """enable or disable a subscription by name"""
    from db import Database

    db = Database()
    if not db.set_enabled(name, enabled):
        print(f"Subscription {name!r} not found", file=sys.stderr)
        return 1
    state = "enabled" if enabled else "disabled"
    print(f"Subscription {name!r} {state}")
    return 0


async def cmd_subscriptions_list() -> int:
    """list all subscriptions with their state"""
    from db import Database

    db = Database()
    subs = db.list_all_subscriptions()
    if not subs:
        print("No subscriptions found. Run: subscriptions sync")
        return 0

    print(f"Subscriptions ({len(subs)}):")
    for s in subs:
        state = "enabled" if s.enabled else "DISABLED"
        gate = "gated" if s.gated else "ungated"
        emb = "+emb" if s.embedding_enabled else ""
        print(f"  [{state:>8s}] {s.name}: {gate} {emb} → {s.channel_name or s.name}")
    return 0


async def cmd_twitter_reload() -> int:
    """rebuild per-cluster workers from config (new accounts, cluster changes)"""
    from scrapers.platforms.twitter.registry import get_twitter_registry

    registry = get_twitter_registry()
    registry.reload()
    print(f"Reloaded TwitterWorkerRegistry:")
    for name, worker in registry.workers.items():
        print(f"  {name}: db={worker.pool._db_file}")
    print(f"  Clusters: {len(registry.workers)}")
    return 0


async def cmd_run() -> int:
    """start the orchestrator + processor (approach b)

    the orchestrator owns the subscription registry refresh, per-subscription
    task reconciliation, platform dispatch, search cadence, and envelope
    normalization -- it feeds normalized envelopes into the queue. the
    pipeline pulls batches, runs two-layer filtering, and publishes to
    Valkey streams
    """
    from db import init_db
    from pipeline.broker import Broker
    from pipeline.pipeline import Pipeline
    from pipeline.orchestrator import Orchestrator
    from models.subscription import SubscriptionRegistry

    init_db()

    queue: asyncio.Queue = asyncio.Queue()
    registry = SubscriptionRegistry()
    broker = Broker()
    pipeline = Pipeline(queue=queue, registry=registry, broker=broker)
    orchestrator = Orchestrator(queue=queue, broker=broker, registry=registry, processor=pipeline)

    logger.info("Scrapyard running. Press Ctrl+C to stop.")

    try:
        await orchestrator.start()
        await orchestrator.run()
    except asyncio.CancelledError:
        pass
    finally:
        await orchestrator.stop()
        await broker.aclose()

    return 0


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

    parser = argparse.ArgumentParser(description="Scrapyard orchestrator")
    parser.add_argument("--search", metavar="QUERY", help="Search X and print normalized envelopes")
    parser.add_argument("--theme", default=None, help="Theme to search for")
    parser.add_argument("--limit", type=int, default=20, help="Max results (default: 20)")
    parser.add_argument("--seed", action="store_true", help="Import accounts from sessions.jsonl")

    subparsers = parser.add_subparsers(dest="command")

    # subscriptions sync
    sync_parser = subparsers.add_parser("subscriptions", help="Subscription registry management")
    sync_sub = sync_parser.add_subparsers(dest="subcommand", required=True)
    sync_sync = sync_sub.add_parser("sync", help="Sync subscriptions.toml → SQLite")
    sync_sub.add_parser("list", help="List all subscriptions (enabled + disabled)")
    enable_parser = sync_sub.add_parser("enable", help="Enable a subscription")
    enable_parser.add_argument("name", help="Subscription name")
    disable_parser = sync_sub.add_parser("disable", help="Disable a subscription")
    disable_parser.add_argument("name", help="Subscription name")

    # run (processor loop)
    subparsers.add_parser("run", help="Start processor + ingest loop")

    # twitter reload
    tw_parser = subparsers.add_parser("twitter", help="Twitter pool management")
    tw_sub = tw_parser.add_subparsers(dest="tw_command", required=True)
    tw_sub.add_parser("reload", help="Reload pool config (new accounts, cluster changes) without restart")

    args = parser.parse_args()

    if args.command == "subscriptions" and args.subcommand == "sync":
        return asyncio.run(cmd_subscriptions_sync())

    if args.command == "subscriptions" and args.subcommand == "list":
        return asyncio.run(cmd_subscriptions_list())

    if args.command == "subscriptions" and args.subcommand == "enable":
        return asyncio.run(cmd_subscriptions_enable(args.name, True))

    if args.command == "subscriptions" and args.subcommand == "disable":
        return asyncio.run(cmd_subscriptions_enable(args.name, False))

    if args.command == "twitter" and args.tw_command == "reload":
        return asyncio.run(cmd_twitter_reload())

    if args.command == "run":
        return asyncio.run(cmd_run())

    if args.seed:
        return asyncio.run(cmd_seed())

    if args.search:
        from settings import themes as theme_registry
        theme = args.theme or next(iter(theme_registry), None)
        if not theme:
            print("No themes configured in themes.toml", file=sys.stderr)
            return 1
        return asyncio.run(cmd_search(args.search, theme, args.limit))

    return asyncio.run(cmd_status())


if __name__ == "__main__":
    raise SystemExit(main())
