"""News sitemap provider (Google News sitemaps and plain sitemaps with ``lastmod``).

Params: ``{url, max_age_h: 48}``. Date per entry: ``news:publication_date`` first, then
``lastmod``; entries without a date, older than ``now - max_age_h`` or with a non-http(s)
``loc`` are dropped; newest first, at most 200.

Dates are always UTC-aware; a date without a timezone is interpreted as UTC.

Safety:
  * XML is parsed with defusedxml (DTDs, entities and external references are refused).
  * Gzip is detected by magic bytes (not by URL) and inflated through a bounded
    ``zlib.decompressobj``: output is capped at 10 MB, past which the sitemap is rejected.
    (The netguard 5 MB cap only covers the transport-level body.)
  * A sitemap index is followed one level deep, at most ``max_children`` (5) child sitemaps,
    and only children on the same host as the index.
  * Fetching goes through PoliteFetcher (robots.txt + per-domain rate limit). The fetcher
    needs Redis, injected through the constructor (see ingestor ``__main__``).
"""

import re
import zlib
from datetime import UTC, datetime, timedelta
from typing import ClassVar
from urllib.parse import unquote, urlsplit

import httpx
import structlog
from dateutil import parser as dateparser
from defusedxml import DefusedXmlException
from defusedxml import ElementTree as SafeET
from newsagent.common.netguard import USER_AGENT
from newsagent.contracts.config import TopicConfig
from newsagent.plugins.polite import PoliteFetcher
from newsagent.plugins.provider import Disallowed, ProviderError, ProviderItem
from redis.asyncio import Redis

log = structlog.get_logger(__name__)

MAX_ITEMS = 200
MAX_CHILDREN = 5
RATE_PER_MIN = 20  # sitemaps are meant to be crawled; an index costs up to 6 requests
MAX_DECOMPRESSED = 10 * 1024 * 1024
DEFAULT_MAX_AGE_H = 48
MAX_AGE_H_LIMIT = 24 * 90
SM_NS = "{http://www.sitemaps.org/schemas/sitemap/0.9}"
NEWS_NS = "{http://www.google.com/schemas/sitemap-news/0.9}"
_SLUG_EXT = re.compile(r"\.(html?|php|aspx?|xml)$", re.IGNORECASE)
_WS = re.compile(r"\s+")


def _now() -> datetime:
    return datetime.now(UTC)


def parse_date(value: str | None) -> datetime | None:
    """ISO-8601 (or anything dateutil reads) -> UTC-aware datetime; naive means UTC."""
    if not value or not value.strip():
        return None
    text = value.strip()
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        try:
            dt = dateparser.parse(text)
        except (ValueError, OverflowError):
            return None
    return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)


def inflate(data: bytes, limit: int = MAX_DECOMPRESSED) -> bytes:
    """Gunzip with a hard cap on the output size (zip-bomb guard)."""
    if data[:2] != b"\x1f\x8b":
        return data
    d = zlib.decompressobj(wbits=31)
    try:
        out = d.decompress(data, limit + 1)
    except zlib.error as e:
        raise ProviderError("sitemap: invalid gzip data") from e
    if len(out) > limit or d.unconsumed_tail:
        raise ProviderError(f"sitemap: decompressed size too large (> {limit} bytes)")
    return out


def _text(el) -> str | None:
    return (el.text or "").strip() or None if el is not None else None


def _http_url(raw: str | None) -> str | None:
    if not raw:
        return None
    parts = urlsplit(raw)
    return raw if parts.scheme.lower() in ("http", "https") and parts.hostname else None


def _slug_title(url: str) -> str:
    segment = [s for s in unquote(urlsplit(url).path).split("/") if s]
    base = _SLUG_EXT.sub("", segment[-1]) if segment else (urlsplit(url).hostname or url)
    return _WS.sub(" ", re.sub(r"[-_+]+", " ", base)).strip() or url


def _parse(content: bytes):
    try:
        return SafeET.fromstring(inflate(content), forbid_dtd=True)
    except DefusedXmlException as e:
        raise ProviderError(f"sitemap: forbidden XML construct ({type(e).__name__})") from e
    except SafeET.ParseError as e:
        raise ProviderError(f"sitemap: invalid XML ({e})") from e


def _entries(root) -> list[ProviderItem]:
    out: list[ProviderItem] = []
    for u in root.iter(f"{SM_NS}url"):
        loc = _http_url(_text(u.find(f"{SM_NS}loc")))
        if loc is None:
            continue
        news = u.find(f"{NEWS_NS}news")
        title = published = publication = None
        date_source = "lastmod"
        if news is not None:
            title = _text(news.find(f"{NEWS_NS}title"))
            published = parse_date(_text(news.find(f"{NEWS_NS}publication_date")))
            publication = _text(news.find(f"{NEWS_NS}publication/{NEWS_NS}name"))
        if published is not None:
            date_source = "news"
        else:
            published = parse_date(_text(u.find(f"{SM_NS}lastmod")))
        out.append(
            ProviderItem(
                url=loc,
                title=_WS.sub(" ", title) if title else _slug_title(loc),
                published_at=published,
                payload={
                    "publication": publication,
                    "source": date_source,
                },
            )
        )
    return out


class SitemapProvider:
    name: ClassVar[str] = "sitemap"
    needs_redis: ClassVar[bool] = True  # PoliteFetcher: robots cache and per-domain rate limit

    def __init__(
        self,
        redis: Redis | None = None,
        user_agent: str = USER_AGENT,
        *,
        now=_now,
        max_children: int = MAX_CHILDREN,
        rate_per_min: float = RATE_PER_MIN,
    ) -> None:
        self._redis = redis
        self._ua = user_agent
        self._now = now
        self._max_children = max_children
        self._rate = rate_per_min

    async def _get(self, polite: PoliteFetcher, url: str) -> bytes:
        try:
            resp = await polite.get(url, rate_per_min=self._rate)
        except TimeoutError as e:
            raise ProviderError(f"sitemap: rate-limit wait exceeded for {url}") from e
        except httpx.HTTPError as e:
            raise ProviderError(f"sitemap: fetch failed for {url}: {e!r}") from e
        if resp.status_code != 200:
            raise ProviderError(f"sitemap: {url} returned HTTP {resp.status_code}")
        return resp.content

    async def fetch(
        self, topic: TopicConfig, params: dict, http: httpx.AsyncClient
    ) -> list[ProviderItem]:
        if self._redis is None:
            raise ProviderError("sitemap: provider has no redis (PoliteFetcher unavailable)")
        url = _http_url(params.get("url"))
        if url is None:
            raise ProviderError("sitemap: params.url must be an http(s) URL")
        max_age_h = params.get("max_age_h", DEFAULT_MAX_AGE_H)
        if (
            isinstance(max_age_h, bool)
            or not isinstance(max_age_h, int | float)
            or not 0 < max_age_h <= MAX_AGE_H_LIMIT
        ):
            raise ProviderError(f"sitemap: max_age_h must be in (0, {MAX_AGE_H_LIMIT}]")
        cutoff = self._now() - timedelta(hours=max_age_h)
        polite = PoliteFetcher(http, self._redis, self._ua)

        root = _parse(await self._get(polite, url))
        items: list[ProviderItem] = []
        if root.tag == f"{SM_NS}sitemapindex":
            host = (urlsplit(url).hostname or "").lower()
            children = [
                c
                for el in root.iter(f"{SM_NS}loc")
                if (c := _http_url(_text(el))) and (urlsplit(c).hostname or "").lower() == host
            ][: self._max_children]
            failures: list[ProviderError] = []
            for child in children:
                try:
                    child_root = _parse(await self._get(polite, child))
                except ProviderError as e:  # incl. Disallowed: skip just that child
                    log.warning("sitemap_child_failed", child=child, error=str(e))
                    failures.append(e)
                    continue
                if child_root.tag == f"{SM_NS}urlset":  # nested indexes are not followed
                    items.extend(_entries(child_root))
            if failures and len(failures) == len(children):
                exc_type = (
                    Disallowed
                    if all(isinstance(f, Disallowed) for f in failures)
                    else ProviderError
                )
                raise exc_type(f"sitemap: all {len(children)} child sitemaps failed: {failures[0]}")
        elif root.tag == f"{SM_NS}urlset":
            items = _entries(root)
        else:
            raise ProviderError(f"sitemap: unexpected root element {root.tag!r}")

        fresh = [i for i in items if i.published_at is not None and i.published_at >= cutoff]
        fresh.sort(key=lambda i: i.published_at, reverse=True)
        seen: set[str] = set()
        out: list[ProviderItem] = []
        for i in fresh:
            if i.url not in seen:
                seen.add(i.url)
                out.append(i)
        return out[:MAX_ITEMS]
