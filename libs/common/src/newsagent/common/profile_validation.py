"""Deterministic TopicProfile validation (spec 4.3 step 2), shared by the profiler and the API.

`validate_profile` never trusts its input: it deduplicates and normalises every list, drops
what breaks a rule (with a human-readable note) and re-validates the result against the
contract. It only raises `ValueError` when the profile cannot be repaired (e.g. fewer than 3
usable queries for a language, or fewer than 5 usable keywords even after padding).
"""

from __future__ import annotations

import re
from collections.abc import Iterable

from newsagent.contracts.topics import TopicProfile
from pydantic import ValidationError

TICKER_RE = re.compile(r"^[A-Z][A-Z0-9.\-]{0,9}$")
MIN_KEYWORD_LEN = 3
MIN_KEYWORDS = 5
MAX_KEYWORDS = 20
MAX_TRUSTED_DOMAINS = 30

# Domains (tags) that make a profile eligible for the scholar query provider.
RESEARCH_DOMAINS = frozenset(
    {
        "research",
        "academic",
        "science",
        "papers",
        "quant",
        "ai",
        "ml",
        "machine-learning",
        "llm",
        "economics",
        "factor-investing",
    }
)


def _words(text: str) -> frozenset[str]:
    return frozenset(text.split())


STOPWORDS_IT = _words(
    """
    a ad al alla alle allo agli ai anche che chi ci col come con contro cui da dal dalla dalle
    dallo dagli dai degli dei del della delle dello di dove e ed era essere gli ha hanno i il
    in io la le lo loro ma mi ne nei nel nella nelle nello negli no non o per perché però più
    poi quale quali quando quanto quella quelle quelli quello questa queste questi questo se
    sei si sia siamo sono su sua sue sugli sui sul sulla sulle sullo suo suoi tra tu tutti tutto
    un una uno vs verso
    """
)
STOPWORDS_EN = _words(
    """
    a about above after again against all am an and any are as at be because been before being
    below between both but by can did do does doing down during each few for from further had
    has have having he her here hers him his how i if in into is it its itself just me more
    most my no nor not now of off on once only or other our out over own same she should so
    some such than that the their them then there these they this those through to too under
    until up very vs was we were what when where which while who whom why will with you your
    """
)
# Generic news words that match almost every article: useless as must-any keywords.
GENERIC_TERMS = _words(
    """
    news notizie notizia update updates aggiornamento aggiornamenti latest ultime ultimo
    today oggi breaking report reports article articolo articoli analysis analisi info
    information informazioni story stories new nuovo nuova nuovi nuove week settimana year anno
    world mondo market markets mercato mercati
    """
)
STOPLIST = STOPWORDS_IT | STOPWORDS_EN | GENERIC_TERMS

_TOKEN_RE = re.compile(r"[\w][\w.\-+&']*", re.UNICODE)
_DOMAIN_RE = re.compile(r"^(?=.{1,253}$)([a-z0-9](?:[a-z0-9\-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$")


def _ws(text: str) -> str:
    return " ".join(text.split())


def tokens(text: str) -> list[str]:
    """Word tokens of `text` with surrounding punctuation stripped."""
    return [t.strip(".-'") for t in _TOKEN_RE.findall(text) if t.strip(".-'")]


def content_tokens(text: str) -> list[str]:
    """Distinct tokens that are not stopwords/generic terms and have >= 3 characters."""
    out: dict[str, str] = {}
    for t in tokens(text):
        if len(t) >= MIN_KEYWORD_LEN and t.casefold() not in STOPLIST:
            out.setdefault(t.casefold(), t)
    return list(out.values())


def is_italian(text: str) -> bool:
    """True when the text contains an Italian stopword that is not also an English one.

    Upper-case acronyms are ignored ("AI chips" is English even though "ai" is Italian).
    """
    words = {t.casefold() for t in tokens(text) if not (len(t) > 1 and t.isupper())}
    return bool(words & (STOPWORDS_IT - STOPWORDS_EN))


def is_ticker_like(value: str) -> bool:
    """A single all-uppercase token (e.g. 'AAPL', 'BRK.B', 'S&P'): must obey TICKER_RE."""
    return (
        not any(c.isspace() for c in value)
        and any(c.isalpha() for c in value)
        and value == value.upper()
    )


def _dedup(values: Iterable[str]) -> list[str]:
    seen: dict[str, str] = {}
    for v in values:
        v = _ws(v)
        if v:
            seen.setdefault(v.casefold(), v)
    return list(seen.values())


def normalize_domain(value: str) -> str | None:
    d = value.strip().lower()
    d = re.sub(r"^[a-z][a-z0-9+.\-]*://", "", d)
    d = d.split("/", 1)[0].split("?", 1)[0].split("#", 1)[0]
    d = d.rsplit("@", 1)[-1].split(":", 1)[0].rstrip(".")
    d = d.removeprefix("www.")
    return d if _DOMAIN_RE.fullmatch(d) else None


def _keyword_ok(k: str) -> bool:
    return len(k) >= MIN_KEYWORD_LEN and k.casefold() not in STOPLIST


def validate_profile(p: TopicProfile, catalog_ids: set[str]) -> tuple[TopicProfile, list[str]]:
    """Return a cleaned copy of `p` and the notes describing what was changed or dropped."""
    notes: list[str] = []

    queries: dict[str, list[str]] = {}
    for lang in p.languages:
        qs = _dedup(p.queries.get(lang, []))
        if len(qs) < len(p.queries.get(lang, [])):
            notes.append(f"duplicate queries removed for {lang}")
        queries[lang] = qs

    keywords: list[str] = []
    for k in _dedup(p.keywords_must_any):
        if _keyword_ok(k):
            keywords.append(k)
        else:
            notes.append(f"keyword {k!r} dropped (generic or shorter than 3 characters)")
    if len(keywords) < MIN_KEYWORDS:
        have = {k.casefold() for k in keywords}
        for q in [q for qs in queries.values() for q in qs]:
            for t in content_tokens(q):
                if len(keywords) >= MIN_KEYWORDS:
                    break
                if t.casefold() not in have:
                    have.add(t.casefold())
                    keywords.append(t)
                    notes.append(f"keyword {t!r} added from queries")
    keywords = keywords[:MAX_KEYWORDS]

    entities: list[str] = []
    for e in _dedup(p.entities):
        if is_ticker_like(e) and not TICKER_RE.fullmatch(e):
            notes.append(f"entity {e!r} dropped (not a valid ticker)")
            continue
        entities.append(e)
    has_ticker = any(TICKER_RE.fullmatch(e) for e in entities)

    domains = _dedup(d.lower() for d in p.domains)

    source_ids: list[str] = []
    for sid in dict.fromkeys(s.strip() for s in p.source_ids):
        if sid in catalog_ids:
            source_ids.append(sid)
        else:
            notes.append(f"source {sid!r} dropped (not an active catalog source)")

    providers: list[str] = []
    for name in dict.fromkeys(p.search_providers):
        if name == "finnhub" and not has_ticker:
            notes.append("search provider 'finnhub' dropped (no ticker among entities)")
            continue
        if name == "scholar_query" and not RESEARCH_DOMAINS & set(domains):
            notes.append("search provider 'scholar_query' dropped (no research domain)")
            continue
        providers.append(name)
    if not providers and not source_ids:
        providers.append("google_news")
        notes.append("search provider 'google_news' added (nothing else would be fetched)")

    trusted: list[str] = []
    for raw in p.trusted_domains:
        d = normalize_domain(raw)
        if d is None:
            notes.append(f"trusted domain {raw!r} dropped (not a domain)")
        elif d not in trusted:
            trusted.append(d)
    trusted = trusted[:MAX_TRUSTED_DOMAINS]

    feeds = list(dict.fromkeys(str(u) for u in p.proposed_feeds))

    data = {
        "description": _ws(p.description),
        "languages": list(p.languages),
        "queries": queries,
        "keywords_must_any": keywords,
        "entities": entities,
        "domains": domains,
        "source_ids": source_ids,
        "proposed_feeds": feeds,
        "search_providers": providers,
        "trusted_domains": trusted,
    }
    try:
        return TopicProfile.model_validate(data), notes
    except ValidationError as exc:
        raise ValueError(f"profile cannot be repaired: {exc}") from exc
