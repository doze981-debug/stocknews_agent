"""EUR-Lex official RSS feeds provider.

Params: ``{feeds: [url, ...]}`` or ``{url: ...}`` (the official feeds are configured per source).
``published_at`` is the act's publication date (``pubDate`` or ``dc:date``) in UTC; a date without
a timezone is read as UTC. Items without a date or without an http(s) link are dropped; the same
act appearing in several feeds is deduplicated by URL, newest first.
"""

import re
from datetime import UTC, datetime
from typing import ClassVar
from urllib.parse import urlsplit

import feedparser
import httpx
from dateutil import parser as dateparser
from newsagent.contracts.config import TopicConfig
from newsagent.plugins.http import get_with_retry
from newsagent.plugins.provider import ProviderError, ProviderItem

MAX_FEEDS = 10
MAX_ITEMS = 300
_CELEX = re.compile(r"CELEX(?::|%3A)([0-9A-Z()_.-]+)", re.IGNORECASE)
_WS = re.compile(r"\s+")


def _http(url) -> bool:
    return isinstance(url, str) and urlsplit(url).scheme.lower() in ("http", "https")


def _date(entry) -> datetime | None:
    parsed = entry.get("published_parsed") or entry.get("updated_parsed")
    if parsed:  # feedparser normalises pubDate / dc:date to UTC
        return datetime(*parsed[:6], tzinfo=UTC)
    raw = entry.get("published") or entry.get("updated")
    if raw:
        try:
            dt = dateparser.parse(raw)
        except (ValueError, OverflowError):
            return None
        return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)
    return None


def parse_feed(content: bytes) -> list[ProviderItem]:
    items: list[ProviderItem] = []
    for e in feedparser.parse(content).entries:
        link, title, published = e.get("link"), _WS.sub(" ", e.get("title") or "").strip(), _date(e)
        if not _http(link) or not title or published is None:
            continue
        m = _CELEX.search(link)
        items.append(
            ProviderItem(
                url=link,
                title=title,
                summary=(_WS.sub(" ", e.get("summary") or "").strip() or None),
                published_at=published,
                payload={"celex": m.group(1) if m else None},
            )
        )
    return items


class EurLexProvider:
    name: ClassVar[str] = "eurlex"

    async def fetch(
        self, topic: TopicConfig, params: dict, http: httpx.AsyncClient
    ) -> list[ProviderItem]:
        feeds = params.get("feeds") or ([params["url"]] if params.get("url") else [])
        if (
            not isinstance(feeds, list)
            or not feeds
            or len(feeds) > MAX_FEEDS
            or not all(_http(f) for f in feeds)
        ):
            raise ProviderError("eurlex: params.feeds (or params.url) must be http(s) feed URLs")
        by_url: dict[str, ProviderItem] = {}
        for feed in feeds:
            resp = await get_with_retry(http, feed)
            for item in parse_feed(resp.content):
                by_url.setdefault(item.url, item)
        out = sorted(by_url.values(), key=lambda i: i.published_at, reverse=True)
        return out[:MAX_ITEMS]
