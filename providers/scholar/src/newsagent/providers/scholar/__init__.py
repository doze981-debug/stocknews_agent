"""Scholarly search provider: arXiv (Atom), OpenAlex and Crossref.

Two modes:
  * ``catalog``: one backend (``params.backend``) with a ``category`` (arXiv) or ``query``.
  * ``query``: arXiv + OpenAlex searched with the topic's queries (max 3).

Items with a DOI get the canonical URL ``https://doi.org/<doi lowercase>`` so the same paper
from different backends dedups by URL; otherwise the unversioned arXiv ``abs`` URL is used.
"""

import asyncio
import html
import re
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import ClassVar

import feedparser
import httpx
import structlog
from newsagent.common.settings import get_settings
from newsagent.contracts.config import TopicConfig
from newsagent.plugins.http import get_with_retry
from newsagent.plugins.provider import ProviderError, ProviderItem

log = structlog.get_logger(__name__)

ARXIV_URL = "http://export.arxiv.org/api/query"
OPENALEX_URL = "https://api.openalex.org/works"
CROSSREF_URL = "https://api.crossref.org/works"
MAX_QUERIES = 3
PER_QUERY = 25
WINDOW_DAYS = 7
SUMMARY_MAX = 2000
AUTHORS_MAX = 10
BACKENDS = ("arxiv", "openalex", "crossref")

_DOI_PREFIX = re.compile(r"^(?:doi:\s*|https?://(?:dx\.)?doi\.org/)", re.IGNORECASE)
_ARXIV_ABS = re.compile(r"arxiv\.org/abs/([^\s?#]+?)(?:v\d+)?(?:[?#].*)?$", re.IGNORECASE)
_TAG = re.compile(r"<[^>]+>")
_WS = re.compile(r"\s+")


def _now() -> datetime:
    return datetime.now(UTC)


def normalize_doi(raw) -> str | None:
    if not isinstance(raw, str):
        return None
    doi = _DOI_PREFIX.sub("", raw.strip()).strip().lower()
    return doi if doi.startswith("10.") else None


def _arxiv_id(url: str | None) -> str | None:
    m = _ARXIV_ABS.search(url or "")
    return m.group(1) if m else None


def _arxiv_abs(arxiv_id: str) -> str:
    return f"https://arxiv.org/abs/{arxiv_id}"


_JATS_ABSTRACT_TITLE = re.compile(
    r"^\s*<(?:jats:)?title>\s*abstract\s*</(?:jats:)?title>", re.IGNORECASE
)
_CAT = re.compile(r"^[A-Za-z0-9.\-*]+$")
ARXIV_MIN_GAP_S = 3.0


def _clean(text, *, markup: bool = False) -> str | None:
    """Normalise whitespace; strip tags only when the source is known to carry markup."""
    if not isinstance(text, str):
        return None
    if markup:
        text = _JATS_ABSTRACT_TITLE.sub("", text)
        text = html.unescape(_TAG.sub(" ", text))
    text = _WS.sub(" ", text).strip()
    if markup:
        # tags were replaced by spaces; undo the space they leave before punctuation
        text = re.sub(r"\s+([.,;:!?)])", r"\1", text)
    return text[:SUMMARY_MAX] or None


def _phrase(text: str) -> str:
    """Quote user text as a single arXiv phrase; quotes/backslashes can't break out."""
    cleaned = _WS.sub(" ", text.replace('"', " ").replace("\\", " ")).strip()
    if not cleaned:
        raise ProviderError("scholar: query empty after sanitisation")
    return f'all:"{cleaned}"'


def _title(text, *, markup: bool = False) -> str:
    if not isinstance(text, str):
        return ""
    if markup:
        text = html.unescape(_TAG.sub("", text))
    return _WS.sub(" ", text).strip()


def _date(value) -> datetime | None:
    """ISO date/datetime string or date-parts list -> UTC datetime."""
    try:
        if isinstance(value, str):
            dt = datetime.fromisoformat(value)
            return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)
        if isinstance(value, list) and value and value[0]:
            y, m, d = (list(value) + [1, 1])[:3]
            return datetime(int(y), int(m or 1), int(d or 1), tzinfo=UTC)
    except (TypeError, ValueError, OverflowError):
        pass
    return None


def _rebuild_abstract(inv) -> str | None:
    if not isinstance(inv, dict) or not inv:
        return None
    slots: dict[int, str] = {}
    for word, positions in inv.items():
        if not isinstance(positions, list):
            continue
        for pos in positions:
            if isinstance(pos, int) and not isinstance(pos, bool):
                slots[pos] = word
    return _clean(" ".join(slots[i] for i in sorted(slots)))


def _payload(id_: str, authors: list[str], venue: str | None) -> dict:
    return {"id": id_, "authors": authors[:AUTHORS_MAX], "venue": venue}


def parse_arxiv(content: bytes) -> list[ProviderItem]:
    feed = feedparser.parse(content)
    out: list[ProviderItem] = []
    for e in feed.entries:
        title = _title(e.get("title"))
        aid = _arxiv_id(e.get("id") or e.get("link"))
        if not title or not aid:
            continue
        doi = normalize_doi(e.get("arxiv_doi"))
        published = e.get("published_parsed")
        out.append(
            ProviderItem(
                url=f"https://doi.org/{doi}" if doi else _arxiv_abs(aid),
                title=title,
                summary=_clean(e.get("summary")),
                published_at=datetime(*published[:6], tzinfo=UTC) if published else None,
                payload=_payload(
                    f"arxiv:{aid}",
                    [a.get("name") for a in e.get("authors", []) if a.get("name")],
                    e.get("arxiv_journal_ref") or "arXiv",
                ),
            )
        )
    return out


def parse_openalex(data: dict) -> list[ProviderItem]:
    out: list[ProviderItem] = []
    for w in data.get("results") or []:
        title = _title(w.get("title") or w.get("display_name"))
        wid = (w.get("id") or "").rsplit("/", 1)[-1]
        if not title or not wid:
            continue
        doi = normalize_doi(w.get("doi"))
        url = f"https://doi.org/{doi}" if doi else None
        if not url:
            locs = [w.get("primary_location") or {}, *(w.get("locations") or [])]
            for loc in locs:
                aid = _arxiv_id((loc or {}).get("landing_page_url"))
                if aid:
                    url = _arxiv_abs(aid)
                    break
        authors = [(a.get("author") or {}).get("display_name") for a in w.get("authorships") or []]
        source = (w.get("primary_location") or {}).get("source") or {}
        out.append(
            ProviderItem(
                url=url or f"https://openalex.org/{wid}",
                title=title,
                summary=_rebuild_abstract(w.get("abstract_inverted_index")),
                published_at=_date(w.get("publication_date")),
                payload=_payload(
                    f"openalex:{wid}", [a for a in authors if a], source.get("display_name")
                ),
            )
        )
    return out


def parse_crossref(data: dict) -> list[ProviderItem]:
    out: list[ProviderItem] = []
    for w in (data.get("message") or {}).get("items") or []:
        doi = normalize_doi(w.get("DOI"))
        titles = w.get("title") or []
        title = _title(titles[0], markup=True) if titles else ""
        if not doi or not title:
            continue
        parts = None
        for key in ("published", "published-online", "published-print", "issued"):
            dp = (w.get(key) or {}).get("date-parts") or [[]]
            if dp[0] and dp[0][0]:
                parts = dp[0]
                break
        authors = []
        for a in w.get("author") or []:
            name = " ".join(p for p in (a.get("given"), a.get("family")) if p) or a.get("name")
            if name:
                authors.append(name)
        venues = w.get("container-title") or []
        out.append(
            ProviderItem(
                url=f"https://doi.org/{doi}",
                title=title,
                summary=_clean(w.get("abstract"), markup=True),
                published_at=_date(parts),
                payload=_payload(f"doi:{doi}", authors, venues[0] if venues else None),
            )
        )
    return out


class ScholarProvider:
    name: ClassVar[str] = "scholar"

    def __init__(
        self,
        now: Callable[[], datetime] = _now,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._now = now
        self._sleep = sleep
        self._monotonic = monotonic
        self._arxiv_lock = asyncio.Lock()
        self._arxiv_last: float | None = None

    async def _arxiv(
        self,
        http: httpx.AsyncClient,
        terms: str,
        since: datetime,
        until: datetime,
    ) -> list[ProviderItem]:
        # Instance-wide gate: arXiv asks for >= 3 s between requests, across all fetches.
        async with self._arxiv_lock:
            if self._arxiv_last is not None:
                remaining = ARXIV_MIN_GAP_S - (self._monotonic() - self._arxiv_last)
                if remaining > 0:
                    await self._sleep(remaining)
            try:
                return await self._arxiv_request(http, terms, since, until)
            finally:
                self._arxiv_last = self._monotonic()

    async def _arxiv_request(
        self, http: httpx.AsyncClient, terms: str, since: datetime, until: datetime
    ) -> list[ProviderItem]:
        window = f"submittedDate:[{since:%Y%m%d%H%M} TO {until:%Y%m%d%H%M}]"
        resp = await get_with_retry(
            http,
            ARXIV_URL,
            params={
                "search_query": f"{terms} AND {window}",
                "sortBy": "submittedDate",
                "sortOrder": "descending",
                "start": 0,
                "max_results": PER_QUERY,
            },
        )
        return parse_arxiv(resp.content)

    async def _json(self, http: httpx.AsyncClient, url: str, params: dict) -> dict:
        resp = await get_with_retry(http, url, params=params)
        try:
            data = resp.json()
        except ValueError as e:
            raise ProviderError(f"{httpx.URL(url).host} returned non-JSON") from e
        if not isinstance(data, dict):
            raise ProviderError(f"{httpx.URL(url).host} returned unexpected payload")
        return data

    async def _openalex(self, http: httpx.AsyncClient, query: str, since: datetime):
        data = await self._json(
            http,
            OPENALEX_URL,
            {
                "search": query,
                "filter": f"from_publication_date:{since:%Y-%m-%d}",
                "per_page": PER_QUERY,
            },
        )
        return parse_openalex(data)

    async def _crossref(self, http: httpx.AsyncClient, query: str, since: datetime):
        params = {
            "query": query,
            "filter": f"from-pub-date:{since:%Y-%m-%d}",
            "rows": PER_QUERY,
        }
        mailto = get_settings().crossref_mailto
        if mailto:
            params["mailto"] = mailto
        return parse_crossref(await self._json(http, CROSSREF_URL, params))

    async def fetch(
        self, topic: TopicConfig, params: dict, http: httpx.AsyncClient
    ) -> list[ProviderItem]:
        mode = params.get("mode", "query")
        until = self._now().astimezone(UTC)
        try:
            days = float(params.get("days", WINDOW_DAYS))
            if isinstance(params.get("days"), bool) or not 0 < days <= 3650:
                raise ValueError
            since = until - timedelta(days=days)
        except (TypeError, ValueError, OverflowError) as e:
            raise ProviderError(f"scholar: invalid days {params.get('days')!r}") from e
        batches: list[list[ProviderItem]] = []
        if mode == "catalog":
            batches.append(await self._catalog(params, http, since, until))
        elif mode == "query":
            queries = [q.strip() for q in topic.queries if q.strip()][:MAX_QUERIES]
            if not queries:
                raise ProviderError("scholar query mode requires non-empty queries")
            errors: list[ProviderError] = []
            for q in queries:
                for call in (
                    lambda q=q: self._arxiv(http, _phrase(q), since, until),
                    lambda q=q: self._openalex(http, q, since),
                ):
                    try:
                        batches.append(await call())
                    except ProviderError as e:
                        log.warning("scholar_backend_failed", error=str(e))
                        errors.append(e)
            if errors and not batches:
                raise errors[0]
        else:
            raise ProviderError(f"scholar: unknown mode {mode!r}")
        seen: set[str] = set()
        items: list[ProviderItem] = []
        for batch in batches:
            for item in batch:
                if item.url not in seen:
                    seen.add(item.url)
                    items.append(item)
        return items

    async def _catalog(self, params, http, since, until) -> list[ProviderItem]:
        backend = params.get("backend")
        if backend not in BACKENDS:
            raise ProviderError(f"scholar: unknown backend {backend!r}")
        query = (params.get("query") or "").strip()
        if backend == "arxiv":
            category = (params.get("category") or "").strip()
            if category and not _CAT.match(category):
                raise ProviderError(f"scholar: invalid arxiv category {category!r}")
            terms = f"cat:{category}.*" if category and "." not in category else f"cat:{category}"
            if not category:
                if not query:
                    raise ProviderError("scholar arxiv catalog requires category or query")
                terms = _phrase(query)
            return await self._arxiv(http, terms, since, until)
        if not query:
            raise ProviderError(f"scholar {backend} catalog requires query")
        if backend == "openalex":
            return await self._openalex(http, query, since)
        return await self._crossref(http, query, since)
