def build_twitter_query(scope: dict) -> str:
    """Build X/Twitter advanced search syntax from a keyword scope dict."""
    parts = []
    parts.extend(f'"{term}"' for term in scope.get("all_of", []))
    if scope.get("any_of"):
        any_clause = " OR ".join(f'"{t}"' for t in scope["any_of"])
        parts.append(f"({any_clause})")
    parts.extend(f'-"{term}"' for term in scope.get("none_of", []))
    return " ".join(parts)

# e.g. scope = {"all_of": ["Moscow"], "any_of": ["strike","drone"], "none_of": ["hotel","tour"]}
# -> 'Moscow ("strike" OR "drone") -"hotel" -"tour"'
