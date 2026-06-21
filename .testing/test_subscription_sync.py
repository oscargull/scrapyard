#!/usr/bin/env python3
"""Tests for per-platform config resolution in subscription_sync."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from db import Subscription, PlatformConfig
from settings import ThemeConfig, ThemePlatformScope
from utils.subscription_sync import (
    _parse_subscription,
    _resolve_platform_config,
)


def _sub(**kw) -> Subscription:
    defaults = dict(
        name="s", sources=["twitter"], output_channel="ch", gated=True,
    )
    defaults.update(kw)
    return Subscription(**defaults)


# -- _resolve_platform_config: scope keyword resolution -------------------

def test_inline_scope_wins_over_theme_and_toplevel():
    sub = _sub(theme="t", scope_any_of=["top"])
    inline = {"twitter": {"scope": {"all_of": ["inline"], "any_of": [], "none_of": []}}}
    pc = _resolve_platform_config("twitter", sub, inline)
    assert pc.all_of == ["inline"]
    assert pc.any_of == []


def test_theme_scope_used_when_no_inline(monkeypatch):
    sub = _sub(theme="t", scope_any_of=["top"])
    import utils.subscription_sync as mod
    monkeypatch.setattr(mod, "themes", {
        "t": ThemeConfig(
            name="t",
            platform_scopes={"twitter": ThemePlatformScope(all_of=["theme"], any_of=[], none_of=[])},
        )
    })
    pc = _resolve_platform_config("twitter", sub, {})
    assert pc.all_of == ["theme"]


def test_toplevel_fallback_when_no_inline_no_theme():
    sub = _sub(scope_all_of=["A"], scope_any_of=["B"], scope_none_of=["C"])
    pc = _resolve_platform_config("twitter", sub, {})
    assert pc.all_of == ["A"]
    assert pc.any_of == ["B"]
    assert pc.none_of == ["C"]


def test_toplevel_fallback_when_theme_has_no_platform(monkeypatch):
    sub = _sub(theme="t", scope_any_of=["top"])
    import utils.subscription_sync as mod
    monkeypatch.setattr(mod, "themes", {"t": ThemeConfig(name="t")})
    pc = _resolve_platform_config("twitter", sub, {})
    assert pc.any_of == ["top"]


def test_empty_scope_when_nothing_configured():
    sub = _sub()
    pc = _resolve_platform_config("twitter", sub, {})
    assert pc.all_of == []
    assert pc.any_of == []
    assert pc.none_of == []


# -- _resolve_platform_config: interval + threshold resolution -----------

def test_inline_interval_wins():
    sub = _sub(theme="t", interval_seconds=10)
    inline = {"twitter": {"interval_seconds": 90}}
    pc = _resolve_platform_config("twitter", sub, inline)
    assert pc.interval_seconds == 90


def test_inline_threshold_wins():
    sub = _sub(theme="t", similarity_threshold=0.5)
    inline = {"twitter": {"similarity_threshold": 0.75}}
    pc = _resolve_platform_config("twitter", sub, inline)
    assert pc.similarity_threshold == 0.75


def test_theme_interval_when_no_inline(monkeypatch):
    sub = _sub(theme="t")
    import utils.subscription_sync as mod
    monkeypatch.setattr(mod, "themes", {
        "t": ThemeConfig(
            name="t",
            platform_scopes={"twitter": ThemePlatformScope(interval_seconds=120)},
        )
    })
    pc = _resolve_platform_config("twitter", sub, {})
    assert pc.interval_seconds == 120


def test_theme_threshold_when_no_inline(monkeypatch):
    sub = _sub(theme="t")
    import utils.subscription_sync as mod
    monkeypatch.setattr(mod, "themes", {
        "t": ThemeConfig(
            name="t",
            platform_scopes={"twitter": ThemePlatformScope(similarity_threshold=0.66)},
        )
    })
    pc = _resolve_platform_config("twitter", sub, {})
    assert pc.similarity_threshold == 0.66


def test_sub_interval_fallback():
    sub = _sub(interval_seconds=45)
    pc = _resolve_platform_config("twitter", sub, {})
    assert pc.interval_seconds == 45


def test_sub_threshold_fallback():
    sub = _sub(similarity_threshold=0.6)
    pc = _resolve_platform_config("twitter", sub, {})
    assert pc.similarity_threshold == 0.6


def test_different_platforms_different_config():
    sub = _sub(sources=["twitter", "telegram"])
    inline = {
        "twitter": {
            "scope": {"all_of": ["tw"], "any_of": [], "none_of": []},
            "interval_seconds": 90,
            "similarity_threshold": 0.65,
        },
        "telegram": {
            "scope": {"all_of": ["tg"], "any_of": [], "none_of": []},
            "interval_seconds": 300,
            "similarity_threshold": 0.55,
        },
    }
    tw = _resolve_platform_config("twitter", sub, inline)
    tg = _resolve_platform_config("telegram", sub, inline)
    assert tw.all_of == ["tw"] and tw.interval_seconds == 90 and tw.similarity_threshold == 0.65
    assert tg.all_of == ["tg"] and tg.interval_seconds == 300 and tg.similarity_threshold == 0.55


# -- _parse_subscription: inline block extraction -------------------------

def test_parse_subscription_extracts_inline_platform_blocks():
    raw = {
        "name": "s",
        "sources": ["twitter", "reddit"],
        "output_channel": "ch",
        "gated": True,
        "twitter": {"scope": {"all_of": ["tw"]}, "interval_seconds": 90, "similarity_threshold": 0.65},
        "reddit": {"scope": {"any_of": ["rd"]}, "interval_seconds": 300},
    }
    sub, inline = _parse_subscription("s", raw)
    assert set(inline.keys()) == {"twitter", "reddit"}
    assert inline["twitter"]["interval_seconds"] == 90
    assert inline["reddit"]["interval_seconds"] == 300
    assert sub.sources == ["twitter", "reddit"]


def test_parse_subscription_ignores_reserved_keys():
    raw = {
        "name": "s",
        "sources": ["twitter"],
        "output_channel": "ch",
        "gated": True,
        "scope": {"any_of": ["top"]},
        "embedding": {"enabled": False},
        "interval_seconds": 60,
    }
    sub, inline = _parse_subscription("s", raw)
    assert inline == {}
    assert sub.scope_any_of == ["top"]
    assert sub.interval_seconds == 60
