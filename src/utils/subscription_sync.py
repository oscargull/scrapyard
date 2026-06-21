#!/usr/bin/env python3
"""sync subscriptions.toml → SQLite

Reads the TOML seed file, upserts each subscription into SQLite, resolves
per-platform config (scope keywords, interval_seconds, similarity_threshold)
for every platform in `sources`, and computes reference embeddings for
embedding-enabled subscriptions (with drift detection: only recompute if
reference_text or model changed)
"""

from __future__ import annotations

import logging
from typing import Optional

from settings import settings, themes
from db import Database, Subscription, PlatformConfig
from filtering.embeddings_client import EmbeddingsClient

logger = logging.getLogger(__name__)

_RESERVED_KEYS = {
    "sources", "channel_name", "theme", "gated", "enabled",
    "scope", "embedding", "interval_seconds", "similarity_threshold",
    "reference_text", "name",
}


def load_subscriptions_toml(toml_path: str) -> list[dict]:
    """parse subscriptions.toml into a list of raw subscription dicts"""
    with open(toml_path, "rb") as f:
        import tomllib
        data = tomllib.load(f)
    result = []
    for key, raw in data.get("subscriptions", {}).items():
        raw["name"] = key
        result.append(raw)
    return result


def _parse_subscription(name: str, raw: dict) -> tuple[Subscription, dict[str, dict]]:
    """parse a raw TOML subscription into (Subscription, inline platform blocks)

    inline platform blocks are tables like [subscriptions.X.twitter] that
    arrive as raw["twitter"] = {"scope": {...}, "interval_seconds": N, ...}
    """
    scope = raw.get("scope", {})
    embedding = raw.get("embedding", {})

    theme_name = raw.get("theme")
    theme = themes.get(theme_name, None) if theme_name else None

    inline_platforms: dict[str, dict] = {}
    for key, val in raw.items():
        if key in _RESERVED_KEYS:
            continue
        if isinstance(val, dict):
            inline_platforms[key] = val

    sub = Subscription(
        name=raw.get("name", name),
        sources=raw.get("sources", []),
        channel_name=raw.get("channel_name"),
        theme=theme_name,
        gated=raw.get("gated", False),
        enabled=raw.get("enabled", True),
        scope_all_of=scope.get("all_of", []),
        scope_any_of=scope.get("any_of", []),
        scope_none_of=scope.get("none_of", []),
        embedding_enabled=embedding.get("enabled", False) if not theme else theme.embedding_enabled,
        reference_text=embedding.get("reference_text") or (theme.reference_text if theme else None),
        similarity_threshold=embedding.get("similarity_threshold"),
        interval_seconds=raw.get("interval_seconds"),
    )
    return sub, inline_platforms


def _resolve_platform_config(
    platform: str,
    sub: Subscription,
    inline_platforms: dict[str, dict],
) -> PlatformConfig:
    """resolve full per-platform config with priority:

    inline subscription block > theme block > subscription top-level > defaults

    every platform in sub.sources gets a row, so runtime lookups never miss
    """
    inline = inline_platforms.get(platform, {})
    inline_scope = inline.get("scope", {})

    theme_cfg = themes.get(sub.theme) if sub.theme else None
    theme_pov = theme_cfg.platform_scopes.get(platform) if theme_cfg else None

    all_of = (
        inline_scope.get("all_of")
        if "all_of" in inline_scope
        else (theme_pov.all_of if theme_pov else sub.scope_all_of)
    )
    any_of = (
        inline_scope.get("any_of")
        if "any_of" in inline_scope
        else (theme_pov.any_of if theme_pov else sub.scope_any_of)
    )
    none_of = (
        inline_scope.get("none_of")
        if "none_of" in inline_scope
        else (theme_pov.none_of if theme_pov else sub.scope_none_of)
    )

    interval_seconds = (
        inline.get("interval_seconds")
        if "interval_seconds" in inline
        else (theme_pov.interval_seconds if theme_pov else sub.interval_seconds)
    )

    similarity_threshold = (
        inline.get("similarity_threshold")
        if "similarity_threshold" in inline
        else (theme_pov.similarity_threshold if theme_pov else sub.similarity_threshold)
    )

    return PlatformConfig(
        all_of=all_of or [],
        any_of=any_of or [],
        none_of=none_of or [],
        interval_seconds=interval_seconds,
        similarity_threshold=similarity_threshold,
    )


async def sync_subscriptions(
    toml_path: Optional[str] = None,
    db: Optional[Database] = None,
    embeddings_client: Optional[EmbeddingsClient] = None,
) -> dict:
    """sync subscriptions.toml into SQLite

    returns a summary: {"synced": [...], "embeddings_computed": [...]}
    """
    toml_path = toml_path or settings.subscriptions_path
    db = db or Database()
    own_embeddings = False
    if embeddings_client is None:
        embeddings_client = EmbeddingsClient()
        own_embeddings = True

    raw_subs = load_subscriptions_toml(toml_path)
    synced: list[str] = []
    embeddings_computed: list[str] = []

    for raw in raw_subs:
        name = raw.get("name", "")
        sub, inline_platforms = _parse_subscription(name, raw)

        if sub.embedding_enabled and sub.reference_text:
            existing = db.get_subscription(sub.name)
            needs_recompute = True
            if existing and existing.reference_embedding is not None:
                if (
                    existing.reference_text == sub.reference_text
                    and existing.embedding_model == settings.embeddings.model
                ):
                    sub.reference_embedding = existing.reference_embedding
                    sub.embedding_model = existing.embedding_model
                    needs_recompute = False

            if needs_recompute:
                try:
                    vector = await embeddings_client.embed_single(sub.reference_text)
                    sub.reference_embedding = vector
                    sub.embedding_model = settings.embeddings.model
                    embeddings_computed.append(sub.name)
                    logger.info(f"Computed reference embedding for {sub.name}")
                except Exception as e:
                    logger.error(f"Failed to embed reference for {sub.name}: {e}")

        db.upsert_subscription(sub)
        db.delete_subscription_platforms(sub.name)

        for platform in sub.sources:
            pc = _resolve_platform_config(platform, sub, inline_platforms)
            db.upsert_subscription_platform(sub.name, platform, pc)

        synced.append(sub.name)

    if own_embeddings:
        await embeddings_client.aclose()

    logger.info(
        f"Sync complete: {len(synced)} synced, "
        f"{len(embeddings_computed)} embeddings computed"
    )
    return {"synced": synced, "embeddings_computed": embeddings_computed}
