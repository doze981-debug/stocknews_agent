"""Deterministic profile used when the LLM is unavailable or over budget (spec 4.5)."""

import itertools

from newsagent.common.profile_validation import (
    MAX_KEYWORDS,
    MIN_KEYWORDS,
    content_tokens,
    is_italian,
    tokens,
)
from newsagent.contracts.topics import MAX_QUERIES_PER_LANG, TopicProfile

MAX_QUERY_LEN = 80
FALLBACK_QUERIES = 5
DESCRIPTION_MAX = 300

# Query/keyword padding so that even a one-word subject ("AI") yields a contract-valid
# profile: 3+ distinct queries and 5+ keywords. The subject itself is always query #1.
_SUFFIXES = {
    "it": ["ultime notizie", "novità", "analisi", "aggiornamenti", "mercati"],
    "en": ["latest news", "developments", "analysis", "outlook", "update"],
}


def _clip(text: str, limit: int) -> str:
    text = " ".join(text.split())
    if len(text) <= limit:
        return text
    cut = text[:limit].rsplit(" ", 1)[0]
    return cut if len(cut) >= 2 else text[:limit]


def _add(out: dict[str, str], value: str, *, min_len: int, max_len: int) -> None:
    value = " ".join(value.split())
    if min_len <= len(value) <= max_len:
        out.setdefault(value.casefold(), value)


def fallback_profile(subject: str) -> TopicProfile:
    """Subject as query, its non-stopword tokens as keywords, google_news only, no sources."""
    subject = " ".join(subject.split()) or "news"
    lang = "it" if is_italian(subject) else "en"
    base = _clip(subject, MAX_QUERY_LEN)
    content = content_tokens(subject)
    words = tokens(subject)

    queries: dict[str, str] = {}
    _add(queries, base, min_len=2, max_len=MAX_QUERY_LEN)
    if content:
        _add(queries, _clip(" ".join(content), MAX_QUERY_LEN), min_len=2, max_len=MAX_QUERY_LEN)
    for suffix in _SUFFIXES[lang]:
        if len(queries) >= FALLBACK_QUERIES:
            break
        head = _clip(subject, MAX_QUERY_LEN - len(suffix) - 1)
        _add(queries, f"{head} {suffix}", min_len=2, max_len=MAX_QUERY_LEN)

    keywords: dict[str, str] = {}
    for t in content:
        _add(keywords, t, min_len=3, max_len=80)
    _add(keywords, _clip(subject, 80), min_len=3, max_len=80)
    for a, b in itertools.pairwise(words):
        if len(keywords) >= MIN_KEYWORDS:
            break
        _add(keywords, f"{a} {b}", min_len=3, max_len=80)
    for suffix in _SUFFIXES[lang]:  # last resort for one-word subjects such as "AI"
        if len(keywords) >= MIN_KEYWORDS:
            break
        _add(keywords, f"{_clip(subject, 80 - len(suffix) - 1)} {suffix}", min_len=3, max_len=80)

    return TopicProfile(
        description=_clip(f"Fallback profile for: {subject}", DESCRIPTION_MAX),
        languages=[lang],
        queries={lang: list(queries.values())[:MAX_QUERIES_PER_LANG]},
        keywords_must_any=list(keywords.values())[:MAX_KEYWORDS],
        search_providers=["google_news"],
    )
