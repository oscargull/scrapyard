#!/usr/bin/env python3
""" settings loaded from TOML at startup.

- config.toml           general config (valkey, storage, embeddings, proxy containers)
- platforms.toml        per-platform scraper config (twitter, reddit, telegram, 4chan, etc)
- sites.toml            per-site webfetch config (TODO)
- subscriptions.toml    seed file for subscription registry (synced to db)
- themes.toml           theme definitions (embedding config, per-platform scopes)
"""

from __future__ import annotations

import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

CONFIG_DIR = Path(__file__).resolve().parent.parent / "config"


@dataclass
class ValkeySettings:
    host: str
    port: int
    db: int
    stream_prefix: str


@dataclass
class StorageSettings:
    sqlite_path: str
    raw_history: bool


@dataclass
class EmbeddingSettings:
    model: str
    endpoint: str
    batch_size: int
    default_similarity_threshold: float


@dataclass
class FilteringSettings:
    min_content_length: int


@dataclass
class DedupSettings:
    ttl_seconds: int


@dataclass
class OrchestratorSettings:
    default_interval_seconds: int
    min_interval_seconds: int
    refresh_interval_seconds: int


@dataclass
class ProxyInstance:
    name: str
    control_api: str
    socks5: str
    rotation_interval_hours: int
    country_filter: str


@dataclass
class TwitterCluster:
    name: str
    accounts: list[str]
    proxy: str
    accounts_db_path: str = ""
    sessions_path: str = ""
    assigned_themes: list[str] = field(default_factory=list)


@dataclass
class ThemePlatformScope:
    all_of: list[str] = field(default_factory=list)
    any_of: list[str] = field(default_factory=list)
    none_of: list[str] = field(default_factory=list)
    interval_seconds: Optional[int] = None
    similarity_threshold: Optional[float] = None


@dataclass
class ThemeConfig:
    name: str
    embedding_enabled: bool = False
    reference_text: Optional[str] = None
    platform_scopes: dict[str, ThemePlatformScope] = field(default_factory=dict)


@dataclass
class TwitterSettings:
    enabled: bool
    library: str
    accounts_db_path: str
    sessions_path: str
    jitter_min_seconds: int
    jitter_max_seconds: int
    clusters: dict[str, TwitterCluster] = field(default_factory=dict)


@dataclass
class Settings:
    # sections
    valkey: ValkeySettings
    storage: StorageSettings
    embeddings: EmbeddingSettings
    filtering: FilteringSettings
    scheduler: OrchestratorSettings
    dedup: DedupSettings
    proxies: dict[str, ProxyInstance]
    twitter: TwitterSettings
    subscriptions_path: str
    themes_path: str
    _unparsed: dict = field(default_factory=dict)

    def resolve_proxy(self, name: str) -> str | None:
        """resolve a proxy container name to its SOCKS5 URL, or None"""
        container = self.proxies.get(name)
        return container.socks5 if container else None


def load_toml(path: Path) -> dict:
    with open(path, "rb") as f:
        return tomllib.load(f)


def load_themes(themes_path: Path = CONFIG_DIR / "themes.toml") -> dict[str, ThemeConfig]:
    if not themes_path.exists():
        return {}
    raw = load_toml(themes_path)
    result: dict[str, ThemeConfig] = {}
    for name, t in raw.get("themes", {}).items():
        scopes: dict[str, ThemePlatformScope] = {}
        for plat, pov in t.items():
            if plat in ("embedding_enabled", "reference_text"):
                continue
            scope = pov.get("scope", {})
            scopes[plat] = ThemePlatformScope(
                all_of=scope.get("all_of", []),
                any_of=scope.get("any_of", []),
                none_of=scope.get("none_of", []),
                interval_seconds=pov.get("interval_seconds"),
                similarity_threshold=pov.get("similarity_threshold"),
            )
        result[name] = ThemeConfig(
            name=name,
            embedding_enabled=t.get("embedding_enabled", False),
            reference_text=t.get("reference_text"),
            platform_scopes=scopes,
        )
    return result


def load_settings(
    config_path: Path = CONFIG_DIR / "config.toml",
    platforms_path: Path = CONFIG_DIR / "platforms.toml",
) -> Settings:
    cfg = load_toml(config_path)
    plat = load_toml(platforms_path)

    proxies: dict[str, ProxyInstance] = {}
    for name, m in cfg.get("proxy", {}).items():
        proxies[name] = ProxyInstance(
            name=name,
            control_api=m["control_api"],
            socks5=m["socks5"],
            rotation_interval_hours=m["rotation_interval_hours"],
            country_filter=m.get("country_filter", ""),
        )

    tw_raw = plat.get("twitter", {})
    clusters: dict[str, TwitterCluster] = {}
    for cname, c in tw_raw.get("clusters", {}).items():
        clusters[cname] = TwitterCluster(
            name=cname,
            accounts=list(c.get("accounts", [])),
            proxy=c.get("proxy", ""),
            accounts_db_path=c.get("accounts_db_path", ""),
            sessions_path=c.get("sessions_path", ""),
            assigned_themes=list(c.get("assigned_themes", [])),
        )

    twitter = TwitterSettings(
        enabled=tw_raw.get("enabled", False),
        library=tw_raw.get("library", "twscrape"),
        accounts_db_path=tw_raw.get("accounts_db_path", "secrets/twitter/twitter_accounts.db"),
        sessions_path=tw_raw.get("sessions_path", ""),
        jitter_min_seconds=tw_raw.get("jitter_min_seconds", 5),
        jitter_max_seconds=tw_raw.get("jitter_max_seconds", 90),
        clusters=clusters,
    )

    return Settings(
        valkey=ValkeySettings(**cfg["valkey"]),
        storage=StorageSettings(**cfg["storage"]),
        embeddings=EmbeddingSettings(**cfg["embeddings"]),
        filtering=FilteringSettings(**cfg["filtering"]),
        scheduler=OrchestratorSettings(**cfg["scheduler"]),
        dedup=DedupSettings(**cfg.get("dedup", {"ttl_seconds": 86400})),
        proxies=proxies,
        twitter=twitter,
        subscriptions_path=str(CONFIG_DIR / "subscriptions.toml"),
        themes_path=str(CONFIG_DIR / "themes.toml"),
        _unparsed={"config": cfg, "platforms": plat},
    )


# module-level singletons imported by the rest of the codebase
settings = load_settings()
themes = load_themes()
