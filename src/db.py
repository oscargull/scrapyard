"""
database access layer 

provides typed CRUD helpers for the subscriptions
table. stateless -- no caching here (models/subscription.py owns the
in-memory registry, per PLAN-sqlite-data-layer Section 3). all modules that
read/write subscriptions go through this class
"""

from __future__ import annotations

import json
import sqlite3
import struct
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional


def _pack_vector(vector: list[float]) -> bytes:
    """pack embedding vector as float32 BLOB for sqlite compatibility"""
    return struct.pack(f"{len(vector)}f", *vector)


def _unpack_vector(blob: bytes) -> list[float]:
    """unpack a float32 BLOB back to a list[float]"""
    count = len(blob) // 4
    return list(struct.unpack(f"{count}f", blob))


@dataclass
class Subscription:
    name: str
    sources: list[str]
    gated: bool
    theme: Optional[str] = None
    channel_name: Optional[str] = None

    enabled: bool = True

    scope_all_of: list[str] = field(default_factory=list)
    scope_any_of: list[str] = field(default_factory=list)
    scope_none_of: list[str] = field(default_factory=list)

    embedding_enabled: bool = False
    reference_text: Optional[str] = None
    reference_embedding: Optional[list[float]] = None
    embedding_model: Optional[str] = None
    similarity_threshold: Optional[float] = None

    interval_seconds: Optional[int] = None
    per_platform_config: dict[str, PlatformConfig] = field(default_factory=dict)


@dataclass
class PlatformConfig:
    """per-platform resolved config: keyword scope + tuning params"""
    all_of: list[str] = field(default_factory=list)
    any_of: list[str] = field(default_factory=list)
    none_of: list[str] = field(default_factory=list)
    interval_seconds: Optional[int] = None
    similarity_threshold: Optional[float] = None


class Database:
    def __init__(self, db_path: Optional[str] = None):
        if db_path is None:
            from settings import settings
            db_path = settings.storage.sqlite_path
        self.db_path = db_path

    @contextmanager
    def get_connection(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # subscriptions
    # -----------------------------------------------------------------

    def upsert_subscription(self, sub: Subscription) -> bool:
        """insert or update a subscription, always returns True"""

        embedding_blob = (
            _pack_vector(sub.reference_embedding) if sub.reference_embedding else None
        )

        sql = """
            INSERT INTO subscriptions (
                name, sources, channel_name, theme, gated,
                enabled,
                scope_all_of, scope_any_of, scope_none_of,
                embedding_enabled, reference_text, reference_embedding, embedding_model, similarity_threshold,
                interval_seconds,
                updated_at
            ) VALUES (
                :name, :sources, :channel_name, :theme, :gated,
                :enabled,
                :scope_all_of, :scope_any_of, :scope_none_of,
                :embedding_enabled, :reference_text, :reference_embedding, :embedding_model, :similarity_threshold,
                :interval_seconds,
                :updated_at
            )
            ON CONFLICT(name) DO UPDATE SET
                sources = excluded.sources,
                channel_name = excluded.channel_name,
                theme = excluded.theme,
                gated = excluded.gated,
                enabled = excluded.enabled,
                scope_all_of = excluded.scope_all_of,
                scope_any_of = excluded.scope_any_of,
                scope_none_of = excluded.scope_none_of,
                embedding_enabled = excluded.embedding_enabled,
                reference_text = excluded.reference_text,
                reference_embedding = excluded.reference_embedding,
                embedding_model = excluded.embedding_model,
                similarity_threshold = excluded.similarity_threshold,
                interval_seconds = excluded.interval_seconds,
                updated_at = excluded.updated_at
        """
        params = {
            "name": sub.name,
            "sources": json.dumps(sub.sources),
            "channel_name": sub.channel_name,
            "theme": sub.theme,
            "gated": int(sub.gated),
            "enabled": int(sub.enabled),
            "scope_all_of": json.dumps(sub.scope_all_of),
            "scope_any_of": json.dumps(sub.scope_any_of),
            "scope_none_of": json.dumps(sub.scope_none_of),
            "embedding_enabled": int(sub.embedding_enabled),
            "reference_text": sub.reference_text,
            "reference_embedding": embedding_blob,
            "embedding_model": sub.embedding_model,
            "similarity_threshold": sub.similarity_threshold,
            "interval_seconds": sub.interval_seconds,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        with self.get_connection() as conn:
            conn.execute(sql, params)
        return True


    def upsert_subscription_platform(
        self,
        subscription: str,
        platform: str,
        pc: PlatformConfig,
    ) -> None:
        sql = """
            INSERT INTO subscription_platforms (
                subscription, platform,
                scope_all_of, scope_any_of, scope_none_of,
                interval_seconds, similarity_threshold
            ) VALUES (
                :subscription, :platform,
                :scope_all_of, :scope_any_of, :scope_none_of,
                :interval_seconds, :similarity_threshold
            )
            ON CONFLICT(subscription, platform) DO UPDATE SET
                scope_all_of = excluded.scope_all_of,
                scope_any_of = excluded.scope_any_of,
                scope_none_of = excluded.scope_none_of,
                interval_seconds = excluded.interval_seconds,
                similarity_threshold = excluded.similarity_threshold
        """
        params = {
            "subscription": subscription,
            "platform": platform,
            "scope_all_of": json.dumps(pc.all_of),
            "scope_any_of": json.dumps(pc.any_of),
            "scope_none_of": json.dumps(pc.none_of),
            "interval_seconds": pc.interval_seconds,
            "similarity_threshold": pc.similarity_threshold,
        }
        with self.get_connection() as conn:
            conn.execute(sql, params)

    def delete_subscription_platforms(self, subscription: str) -> None:
        with self.get_connection() as conn:
            conn.execute(
                "DELETE FROM subscription_platforms WHERE subscription = :s",
                {"s": subscription},
            )

    def load_subscription_platforms(self) -> dict[str, dict[str, PlatformConfig]]:
        with self.get_connection() as conn:
            rows = conn.execute("SELECT * FROM subscription_platforms").fetchall()
        result: dict[str, dict[str, PlatformConfig]] = {}
        for row in rows:
            result.setdefault(row["subscription"], {})[row["platform"]] = PlatformConfig(
                all_of=json.loads(row["scope_all_of"]),
                any_of=json.loads(row["scope_any_of"]),
                none_of=json.loads(row["scope_none_of"]),
                interval_seconds=row["interval_seconds"],
                similarity_threshold=row["similarity_threshold"],
            )
        return result

    def get_subscription(self, name: str) -> Optional[Subscription]:
        with self.get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM subscriptions WHERE name = :name", {"name": name}
            ).fetchone()
        return self._row_to_subscription(row) if row else None

    def list_active_subscriptions(self) -> list[Subscription]:
        with self.get_connection() as conn:
            rows = conn.execute("SELECT * FROM subscriptions WHERE enabled = 1").fetchall()
        scopes = self.load_subscription_platforms()
        return [self._row_to_subscription(r, scopes) for r in rows]

    def list_all_subscriptions(self) -> list[Subscription]:
        with self.get_connection() as conn:
            rows = conn.execute("SELECT * FROM subscriptions").fetchall()
        scopes = self.load_subscription_platforms()
        return [self._row_to_subscription(r, scopes) for r in rows]

    def delete_subscription(self, name: str) -> None:
        with self.get_connection() as conn:
            conn.execute("DELETE FROM subscriptions WHERE name = :name", {"name": name})

    def set_enabled(self, name: str, enabled: bool) -> bool:
        """enable or disable a subscription, returns False if not found"""
        with self.get_connection() as conn:
            cur = conn.execute(
                "UPDATE subscriptions SET enabled = :enabled, updated_at = :now WHERE name = :name",
                {
                    "name": name,
                    "enabled": int(enabled),
                    "now": datetime.now(timezone.utc).isoformat(),
                },
            )
            return cur.rowcount > 0

    @staticmethod
    def _row_to_subscription(
        row: sqlite3.Row,
        scopes: Optional[dict[str, dict[str, dict]]] = None,
    ) -> Subscription:
        return Subscription(
            name=row["name"],
            sources=json.loads(row["sources"]),
            channel_name=row["channel_name"],
            theme=row["theme"],
            gated=bool(row["gated"]),
            enabled=bool(row["enabled"]),
            scope_all_of=json.loads(row["scope_all_of"]),
            scope_any_of=json.loads(row["scope_any_of"]),
            scope_none_of=json.loads(row["scope_none_of"]),
            embedding_enabled=bool(row["embedding_enabled"]),
            reference_text=row["reference_text"],
            reference_embedding=(
                _unpack_vector(row["reference_embedding"])
                if row["reference_embedding"]
                else None
            ),
            embedding_model=row["embedding_model"],
            similarity_threshold=row["similarity_threshold"],
            interval_seconds=row["interval_seconds"],
            per_platform_config=scopes.get(row["name"], {}) if scopes else {},
        )

# ------------------------------------------------------------------
# Schema / initialization (folded from data/db_init.py)
# ------------------------------------------------------------------

SCHEMA = """

-- ============================================
-- SUBSCRIPTIONS TABLE (dec-010, dec-012)
-- ============================================
-- the runtime source of truth for subscriptions. seeded from
-- subscriptions.toml via `scrapyard subscriptions sync` (PLAN-subscriptions-
-- config Section 5). after sync, live state lives here, not in TOML

CREATE TABLE IF NOT EXISTS subscriptions (
    name                    TEXT PRIMARY KEY,
    sources                 TEXT NOT NULL,             -- JSON array
    channel_name            TEXT,                       -- Valkey stream key suffix (NULL = use name)
    theme                   TEXT,                      -- themes.toml ref

    gated                   INTEGER NOT NULL DEFAULT 0,

    -- enable/disable (settable from TOML or CLI). disabled subs are skipped
    -- by list_active_subscriptions() and thus by the cache refresh
    enabled                INTEGER NOT NULL DEFAULT 1,

    -- Layer 1: keyword scope (dec-012)
    scope_all_of            TEXT NOT NULL DEFAULT '[]',
    scope_any_of            TEXT NOT NULL DEFAULT '[]',
    scope_none_of            TEXT NOT NULL DEFAULT '[]',

    -- Layer 2: embedding similarity (dec-012)
    embedding_enabled       INTEGER NOT NULL DEFAULT 0,
    reference_text          TEXT,
    reference_embedding     BLOB,                      -- packed float32
    embedding_model         TEXT,
    similarity_threshold    REAL,                      -- NULL = global default

    -- per-subscription search cadence (NULL = use global scheduler default)
    interval_seconds         INTEGER,

    created_at              TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at              TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================
-- SUBSCRIPTION SCOPES (per-platform keyword scope)
-- ============================================
-- stores per-platform config (keyword scope + tuning) resolved from
-- subscriptions.toml / themes.toml at sync time. hot path reads DB only

CREATE TABLE IF NOT EXISTS subscription_platforms (
    subscription            TEXT NOT NULL,
    platform                TEXT NOT NULL,
    scope_all_of            TEXT NOT NULL DEFAULT '[]',
    scope_any_of            TEXT NOT NULL DEFAULT '[]',
    scope_none_of           TEXT NOT NULL DEFAULT '[]',
    interval_seconds        INTEGER,
    similarity_threshold    REAL,
    PRIMARY KEY (subscription, platform),
    FOREIGN KEY (subscription) REFERENCES subscriptions(name) ON DELETE CASCADE
);


"""


def _migrate(conn: sqlite3.Connection) -> None:
    """rename subscription_scopes → subscription_platforms, add columns, rename output_channel → channel_name"""
    cur = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='subscription_scopes'"
    )
    if cur.fetchone():
        conn.execute("ALTER TABLE subscription_scopes RENAME TO subscription_platforms")
    cur = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='subscription_platforms'"
    )
    if cur.fetchone():
        cols = {r[1] for r in conn.execute("PRAGMA table_info(subscription_platforms)")}
        if "interval_seconds" not in cols:
            conn.execute("ALTER TABLE subscription_platforms ADD COLUMN interval_seconds INTEGER")
        if "similarity_threshold" not in cols:
            conn.execute("ALTER TABLE subscription_platforms ADD COLUMN similarity_threshold REAL")

    cur = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='subscriptions'"
    )
    if cur.fetchone():
        cols = {r[1] for r in conn.execute("PRAGMA table_info(subscriptions)")}
        if "output_channel" in cols and "channel_name" not in cols:
            conn.execute("ALTER TABLE subscriptions RENAME COLUMN output_channel TO channel_name")


def init_db(db_path: str | None = None) -> None:
    """create all tables if they don't exist"""
    if db_path is None:
        from settings import settings
        db_path = settings.storage.sqlite_path

    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        _migrate(conn)
        conn.executescript(SCHEMA)
        conn.commit()
    print(f"- Database initialized at {db_path}")


if __name__ == "__main__":
    import argparse
    from pathlib import Path

    parser = argparse.ArgumentParser(description="initialize Scrapyard's SQLite schema")
    parser.add_argument("--db-path", default=None, help="override the SQLite file path")
    args = parser.parse_args()
    init_db(args.db_path)
