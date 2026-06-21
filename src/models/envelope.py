#!/usr/bin/env python3
"""universal envelope for fetched data objects

the envelope is the shared data contract across all platforms (PLAN §4).
it is a dict, not a class hierarchy -- workers produce raw platform objects,
these functions convert them, and filtering/publishing operate on the dict.
this keeps platform-specific quirks out of shared pipeline code

shape:
    {
        "source": "twitter",
        "content": str,                  # text to filter/embed
        "author": str,
        "author_followers": int | None,  # author follower count (best-effort)
        "author_account_age_days": int | None,  # account age at post time (best-effort)
        "engagement_score": int | None,  # primary like/interaction count (best-effort)
        "timestamp": str,                # ISO 8601
        "url": str | None,
        "dedup_key": str,                # platform-stable unique id (see dec-015)
        "embedding": list[float] | None, # populated by filtering, not here
        "embedding_model": str | None,
        "relevance_score": float | None, # populated by filtering, not here
        "raw_metadata": dict,            # platform-specific extras, untouched
    }
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any


def normalize_twitter(raw_tweet: Any) -> dict:
    """convert a twscrape Tweet object into the universal envelope"""

    # twscrape Tweet exposes attributes directly; .dict() gives the full
    # nested structure which we stash in raw_metadata for consumers that
    # want more than the common fields (e.g. retweet/quote chains, media)
    raw_dict = _tweet_to_dict(raw_tweet)

    user = raw_tweet.user
    author = getattr(user, "username", "") if user else ""
    author_followers = _coerce_int(getattr(user, "followersCount", None)) if user else None
    author_account_age_days = _account_age_days(getattr(user, "created", None), raw_tweet.date)
    engagement_score = _coerce_int(getattr(raw_tweet, "likeCount", None))
    timestamp = _to_iso(raw_tweet.date)
    content = raw_tweet.rawContent or ""
    url = getattr(raw_tweet, "url", None)
    # dedup_key: the stable tweet id, used by the processor to skip
    # repeated scrapes of the same item across subscription re-searches
    # (see dec-015). twscrape exposes id as an int; cast for consistency
    dedup_key = str(getattr(raw_tweet, "id", "")) or url or ""

    return {
        "source": "twitter",
        "content": content,
        "author": author,
        "author_followers": author_followers,
        "author_account_age_days": author_account_age_days,
        "engagement_score": engagement_score,
        "timestamp": timestamp,
        "url": url,
        "dedup_key": dedup_key,
        "embedding": None,
        "embedding_model": None,
        "relevance_score": None,
        "raw_metadata": raw_dict,
    }


# -- future platform normalizers (stubs, not yet implemented) ------------

def normalize_reddit(raw_submission_or_comment: Any) -> dict:
    raise NotImplementedError("Reddit normalizer not yet implemented (PRAW worker pending)")


def normalize_telegram(raw_message: Any) -> dict:
    raise NotImplementedError("telegram normalizer not yet implemented (Telethon worker pending)")


def normalize_4chan(raw_post: Any) -> dict:
    raise NotImplementedError("4chan normalizer not yet implemented (JSON API worker pending)")


# -- helpers ---------------------------------------------------------------

def _to_iso(dt: Any) -> str:
    """best-effort ISO 8601 string from a datetime or string"""
    if dt is None:
        return ""
    if isinstance(dt, datetime):
        return dt.isoformat()
    return str(dt)


def _coerce_int(value: Any) -> int | None:
    """best-effort int from counters that are occasionally str/None"""
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _account_age_days(created: Any, posted: Any) -> int | None:
    """whole-day span from account creation to post time, best-effort

    both inputs may be datetime or ISO-ish strings. returns None if either
    is missing or unparseable
    """
    created_dt = _to_dt(created)
    posted_dt = _to_dt(posted)
    if created_dt is None or posted_dt is None:
        return None
    delta = posted_dt - created_dt
    return max(0, int(delta.total_seconds() // 86400))


def _to_dt(value: Any) -> datetime | None:
    """parse a datetime or ISO-ish string to an aware datetime"""
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        try:
            dt = datetime.fromisoformat(str(value))
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _tweet_to_dict(tweet: Any) -> dict:
    """serialize a twscrape Tweet to a plain dict, falling back gracefully

    twscrape's JSONTrait.dict() uses dataclasses.asdict, which recurses into
    nested dataclasses (User, Media, etc.). if the object isn't a dataclass
    with .dict(), we fall back to vars() or a minimal extraction
    """
    if hasattr(tweet, "dict") and callable(tweet.dict):
        try:
            return tweet.dict()
        except Exception:
            pass
    if hasattr(tweet, "__dataclass_fields__"):
        from dataclasses import asdict

        try:
            return asdict(tweet)
        except Exception:
            pass
    return {"_raw": str(tweet)}
