#!/usr/bin/env python3
"""Tests for the pure-logic pipeline pieces: normalizer + keyword filter."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone

from filtering.keyword_filter import compile_keyword_filter
from filtering.embedding_filter import cosine_similarity
from models.envelope import normalize_twitter


# -- lightweight stand-ins for twscrape models (avoid network/db deps) ----

@dataclass
class FakeUser:
    username: str = "testuser"


@dataclass
class FakeTweet:
    id: int = 1
    id_str: str = "1"
    url: str = "https://x.com/testuser/status/1"
    date: datetime = field(default_factory=lambda: datetime(2025, 1, 1, tzinfo=timezone.utc))
    user: FakeUser = field(default_factory=FakeUser)
    rawContent: str = "Hello world"
    lang: str = "en"


@dataclass
class FakeUserFull:
    username: str = "testuser"
    followersCount: int = 1234
    created: datetime = field(
        default_factory=lambda: datetime(2020, 1, 1, tzinfo=timezone.utc)
    )


@dataclass
class FakeTweetFull:
    id: int = 2
    id_str: str = "2"
    url: str = "https://x.com/testuser/status/2"
    date: datetime = field(default_factory=lambda: datetime(2025, 1, 1, tzinfo=timezone.utc))
    user: FakeUserFull = field(default_factory=FakeUserFull)
    rawContent: str = "Hello world"
    lang: str = "en"
    likeCount: int = 42


def test_normalize_twitter_basic_fields():
    tweet = FakeTweet(rawContent="Breaking: market moves", user=FakeUser(username="newsbot"))
    env = normalize_twitter(tweet)

    assert env["source"] == "twitter"
    assert env["content"] == "Breaking: market moves"
    assert env["author"] == "newsbot"
    assert env["timestamp"] == "2025-01-01T00:00:00+00:00"
    assert env["url"] == "https://x.com/testuser/status/1"


def test_normalize_twitter_filter_fields_left_none():
    env = normalize_twitter(FakeTweet())
    assert env["embedding"] is None
    assert env["embedding_model"] is None
    assert env["relevance_score"] is None


def test_normalize_twitter_raw_metadata_populated():
    env = normalize_twitter(FakeTweet())
    assert isinstance(env["raw_metadata"], dict)
    assert env["raw_metadata"]["id"] == 1


def test_normalize_twitter_empty_content():
    env = normalize_twitter(FakeTweet(rawContent=""))
    assert env["content"] == ""


def test_normalize_twitter_extracts_author_engagement_fields():
    env = normalize_twitter(FakeTweetFull())

    assert env["author_followers"] == 1234
    assert env["engagement_score"] == 42
    # created 2020-01-01, posted 2025-01-01 -> 5 years incl. 2024 leap day
    assert env["author_account_age_days"] == 1827


def test_normalize_twitter_engagement_fields_none_when_missing():
    env = normalize_twitter(FakeTweet())

    # Bare FakeUser has no followersCount/created, FakeTweet has no likeCount.
    assert env["author_followers"] is None
    assert env["author_account_age_days"] is None
    assert env["engagement_score"] is None


def test_keyword_filter_all_of():
    match = compile_keyword_filter({"all_of": ["bitcoin", "ETF"]})
    assert match("Bitcoin ETF approved") is True
    assert match("Bitcoin mining") is False


def test_keyword_filter_any_of():
    match = compile_keyword_filter({"any_of": ["gold", "silver"]})
    assert match("gold prices up") is True
    assert match("silver drops") is True
    assert match("copper steady") is False


def test_keyword_filter_none_of():
    match = compile_keyword_filter({"none_of": ["spam", "giveaway"]})
    assert match("normal tweet") is True
    assert match("free giveaway now") is False


def test_keyword_filter_combined_scope():
    match = compile_keyword_filter(
        {"all_of": ["ukraine"], "any_of": ["front", "counter"], "none_of": ["spam"]}
    )
    assert match("Ukraine counter-offensive reported") is True
    assert match("Ukraine news") is False            # missing any_of term
    assert match("Ukraine front spam promo") is False  # none_of hit


def test_keyword_filter_empty_scope_passes_all():
    match = compile_keyword_filter({})
    assert match("anything") is True


def test_keyword_filter_case_insensitive():
    match = compile_keyword_filter({"all_of": ["MOSCOW"]})
    assert match("moscow news today") is True
    assert match("Moscow says") is True


def test_cosine_similarity_identical():
    vec = [1.0, 0.0, 0.0]
    assert cosine_similarity(vec, vec) == 1.0


def test_cosine_similarity_orthogonal():
    assert cosine_similarity([1.0, 0.0], [0.0, 1.0]) == 0.0


def test_cosine_similarity_zero_vector():
    assert cosine_similarity([0.0, 0.0], [1.0, 1.0]) == 0.0


# -- query builder tests (pre-fetch Twitter query construction) ----------

def test_query_builder_all_of():
    from filtering.query_builders import build_twitter_query
    q = build_twitter_query({"all_of": ["Moscow", "strike"]})
    assert '"Moscow"' in q
    assert '"strike"' in q


def test_query_builder_any_of_or_clause():
    from filtering.query_builders import build_twitter_query
    q = build_twitter_query({"any_of": ["drone", "explosion"]})
    assert 'OR' in q
    assert '"drone"' in q


def test_query_builder_none_of_exclusion():
    from filtering.query_builders import build_twitter_query
    q = build_twitter_query({"none_of": ["hotel", "tour"]})
    assert '-"hotel"' in q
    assert '-"tour"' in q


def test_query_builder_combined_scope():
    from filtering.query_builders import build_twitter_query
    q = build_twitter_query({
        "all_of": ["Moscow"],
        "any_of": ["strike", "drone"],
        "none_of": ["hotel", "tour"],
    })
    assert '"Moscow"' in q
    assert 'OR' in q
    assert '-"hotel"' in q


def test_query_builder_empty_scope():
    from filtering.query_builders import build_twitter_query
    assert build_twitter_query({}) == ""


# -- embedding filter tests ----------------------------------------------

def test_score_similarity_identical_vectors():
    from filtering.embedding_filter import score_similarity
    vec = [1.0, 0.0, 0.0]
    assert score_similarity({"embedding": vec}, vec) == 1.0


def test_score_similarity_different_vectors():
    from filtering.embedding_filter import score_similarity
    a = [1.0, 0.0]
    b = [0.0, 1.0]
    assert score_similarity({"embedding": a}, b) == 0.0


def test_passes_threshold():
    from filtering.embedding_filter import passes_threshold
    assert passes_threshold(0.85, 0.75) is True
    assert passes_threshold(0.70, 0.75) is False


# -- db round-trip tests -------------------------------------------------

def test_subscription_db_roundtrip(tmp_path):
    from db import Database, Subscription
    db = Database(str(tmp_path / "test.db"))
    # manually create schema
    import sqlite3
    from db import SCHEMA
    with sqlite3.connect(str(tmp_path / "test.db")) as conn:
        conn.executescript(SCHEMA)
        conn.commit()

    sub = Subscription(
        name="test_roundtrip",
        sources=["twitter"],
        output_channel="social_feed:sub:test_roundtrip",
        gate_on_match=True,
        scope_all_of=["Moscow"],
        scope_any_of=["strike"],
        embedding_enabled=True,
        reference_text="test reference",
        reference_embedding=[0.1, 0.2, 0.3],
        embedding_model="nomic-embed-text-v1.5",
    )
    db.upsert_subscription(sub)
    got = db.get_subscription("test_roundtrip")
    assert got.name == "test_roundtrip"
    assert got.scope_all_of == ["Moscow"]
    assert got.scope_any_of == ["strike"]
    assert got.embedding_enabled is True
    # float32 BLOB round-trip -- approximate due to float32 precision loss
    assert len(got.reference_embedding) == 3
    assert abs(got.reference_embedding[0] - 0.1) < 1e-6
    assert abs(got.reference_embedding[1] - 0.2) < 1e-6
    assert abs(got.reference_embedding[2] - 0.3) < 1e-6
    db.delete_subscription("test_roundtrip")


# -- Filterer tests (two-layer gate logic, decoupled from broker/DB) ------

import asyncio

from db import Subscription
from models.subscription import ActiveSubscription, SubscriptionRegistry


class _FakeRegistry(SubscriptionRegistry):
    """A registry that serves pre-built ActiveSubscriptions without SQLite."""

    def __init__(self, subs: list[ActiveSubscription]):
        # Bypass the SQLite-loading __init__ of the real class.
        self._subscriptions = subs
        self._refresh_interval = 60
        self._refresh_task = None
        self._db = None


def _active_sub(
    *,
    name: str,
    sources: list[str],
    gate_on_match: bool = True,
    scope: dict | None = None,
    embedding_enabled: bool = False,
    reference_embedding: list[float] | None = None,
) -> ActiveSubscription:
    scope = scope or {}
    sub = Subscription(
        name=name,
        sources=sources,
        output_channel=f"social_feed:sub:{name}",
        gate_on_match=gate_on_match,
        scope_all_of=scope.get("all_of", []),
        scope_any_of=scope.get("any_of", []),
        scope_none_of=scope.get("none_of", []),
        embedding_enabled=embedding_enabled,
        reference_embedding=reference_embedding,
    )
    return ActiveSubscription(sub)


def _envelope(content: str, source: str = "twitter") -> dict:
    return {
        "source": source,
        "content": content,
        "author": "a",
        "timestamp": "2025-01-01T00:00:00+00:00",
        "url": None,
        "embedding": None,
        "embedding_model": None,
        "relevance_score": None,
        "raw_metadata": {},
    }


def test_filterer_ungated_publishes_immediately():
    from routing.filterer import Filterer

    sub = _active_sub(name="firehose", sources=["twitter"], gate_on_match=False)
    registry = _FakeRegistry([sub])
    filterer = Filterer(registry)

    result = asyncio.run(filterer.filter([_envelope("anything goes")]))

    assert result["published"] == [(sub, result["published"][0][1])]
    assert result["needs_embedding"] == []


def test_filterer_layer1_match_gated_no_embedding():
    from routing.filterer import Filterer

    sub = _active_sub(
        name="moscow",
        sources=["twitter"],
        gate_on_match=True,
        scope={"all_of": ["Moscow"]},
    )
    registry = _FakeRegistry([sub])
    filterer = Filterer(registry)

    result = asyncio.run(filterer.filter([_envelope("Moscow strike reported")]))

    assert result["published"] == [(sub, result["published"][0][1])]
    assert result["needs_embedding"] == []


def test_filterer_layer1_miss_skips_subscription():
    from routing.filterer import Filterer

    sub = _active_sub(
        name="moscow",
        sources=["twitter"],
        gate_on_match=True,
        scope={"all_of": ["Moscow"]},
    )
    registry = _FakeRegistry([sub])
    filterer = Filterer(registry)

    result = asyncio.run(filterer.filter([_envelope("nice weather today")]))

    assert result["published"] == []
    assert result["needs_embedding"] == []


def test_filterer_layer2_defers_to_embedding_batch():
    from routing.filterer import Filterer

    ref = [1.0, 0.0, 0.0]
    sub = _active_sub(
        name="semantic",
        sources=["twitter"],
        gate_on_match=True,
        scope={"any_of": ["market"]},
        embedding_enabled=True,
        reference_embedding=ref,
    )
    registry = _FakeRegistry([sub])
    filterer = Filterer(registry)  # no embeddings client -> score_and_publish is a no-op

    env = _envelope("market is moving")
    result = asyncio.run(filterer.filter([env]))

    assert result["published"] == []
    assert len(result["needs_embedding"]) == 1
    assert result["needs_embedding"][0][1] == [sub]


def test_filterer_score_and_publish_publishes_above_threshold():
    from routing.filterer import Filterer

    class _FakeEmbeddings:
        async def embed_batch(self, texts):
            # Identical to reference -> cosine similarity 1.0.
            return [[1.0, 0.0, 0.0] for _ in texts]

    sub = _active_sub(
        name="semantic",
        sources=["twitter"],
        gate_on_match=True,
        scope={"any_of": ["market"]},
        embedding_enabled=True,
        reference_embedding=[1.0, 0.0, 0.0],
    )
    registry = _FakeRegistry([sub])
    filterer = Filterer(registry, _FakeEmbeddings())

    env = _envelope("market is moving")
    published: list[tuple] = []

    async def on_publish(active_sub, envelope):
        published.append((active_sub, envelope))

    needs = [(env, [sub])]
    asyncio.run(filterer.score_and_publish(needs, on_publish))

    assert len(published) == 1
    assert published[0][0] == sub
    assert published[0][1]["relevance_score"] == 1.0


def test_filterer_score_and_publish_skips_below_threshold():
    from routing.filterer import Filterer

    class _FakeEmbeddings:
        async def embed_batch(self, texts):
            # Orthogonal to reference -> cosine similarity 0.0.
            return [[0.0, 1.0, 0.0] for _ in texts]

    sub = _active_sub(
        name="semantic",
        sources=["twitter"],
        gate_on_match=True,
        scope={"any_of": ["market"]},
        embedding_enabled=True,
        reference_embedding=[1.0, 0.0, 0.0],
    )
    registry = _FakeRegistry([sub])
    filterer = Filterer(registry, _FakeEmbeddings())

    env = _envelope("market is moving")
    published: list[tuple] = []

    async def on_publish(active_sub, envelope):
        published.append((active_sub, envelope))

    asyncio.run(filterer.score_and_publish([(env, [sub])], on_publish))

    assert published == []


def test_filterer_source_mismatch_excludes_subscription():
    from routing.filterer import Filterer

    sub = _active_sub(name="reddit_only", sources=["reddit"], gate_on_match=False)
    registry = _FakeRegistry([sub])
    filterer = Filterer(registry)

    result = asyncio.run(filterer.filter([_envelope("hello", source="twitter")]))

    assert result["published"] == []
    assert result["needs_embedding"] == []
