#!/usr/bin/env python3
"""Layer 1 relevance filtering: keyword scope

keyword predicate compiled from a scope definition and run on every item before Layer 2 (embedding similarity, which lives in
``embedding_filter.py``). operates only on normalized envelopes platform-agnostic
"""

from __future__ import annotations

from collections.abc import Callable


def compile_keyword_filter(scope: dict) -> Callable[[str], bool]:
    """build a pure predicate from a keyword scope definition

    scope = {"all_of": [...], "any_of": [...], "none_of": [...]}
    returns a callable: content_str -> bool (True = passes the gate)

    matching is case-insensitive word-boundary substring. ``all_of`` terms
    must ALL appear; ``any_of`` at least one must appear; ``none_of`` none
    may appear. empty lists are treated as no constraint (vacuously true)
    """
    all_of = [t.lower() for t in scope.get("all_of", [])]
    any_of = [t.lower() for t in scope.get("any_of", [])]
    none_of = [t.lower() for t in scope.get("none_of", [])]
 
    def _match(content: str) -> bool:
        text = content.lower()
        if any(t in text for t in none_of):
            return False
        if all_of and not all(t in text for t in all_of):
            return False
        if any_of and not any(t in text for t in any_of):
            return False
        return True

    return _match
