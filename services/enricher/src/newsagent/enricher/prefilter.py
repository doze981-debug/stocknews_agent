"""Keyword prefilter: cheap per-topic relevance scores before any LLM call."""

import re

from newsagent.contracts.config import TopicConfig


def _pattern(term: str, flags: int = 0) -> re.Pattern[str]:
    return re.compile(r"(?<!\w)" + re.escape(term) + r"(?!\w)", flags)


def keyword_scores(text: str, topics: list[TopicConfig]) -> dict[str, int]:
    """Number of distinct keyword/query terms (case-insensitive) and entities (case-sensitive)
    found in `text`, per topic id."""
    scores: dict[str, int] = {}
    for t in topics:
        if not text:
            scores[t.id] = 0
            continue
        terms: dict[str, str] = {}
        for term in [*t.keywords_must_any, *t.queries]:
            if term.strip():
                terms.setdefault(term.casefold(), term)
        n = sum(1 for term in terms.values() if _pattern(term, re.IGNORECASE).search(text))
        ents = {e for e in t.entities if e.strip()}
        n += sum(1 for e in ents if _pattern(e).search(text))
        scores[t.id] = n
    return scores


def _norm_domain(d: str) -> str:
    d = d.strip().lower()
    return d.removeprefix("www.")


def candidate_topics(scores: dict[str, int], domain: str, topics: list[TopicConfig]) -> list[str]:
    dom = _norm_domain(domain)
    out: list[str] = []
    for t in topics:
        if t.id in out:
            continue
        if scores.get(t.id, 0) > 0 or any(_norm_domain(x) == dom for x in t.trusted_domains):
            out.append(t.id)
    return out
