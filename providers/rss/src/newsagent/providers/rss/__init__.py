"""RSS/Atom provider, including Google News search feeds and RSSHub routes."""

import asyncio
from datetime import UTC, datetime
from typing import ClassVar
from urllib.parse import quote

import feedparser
import httpx
import structlog
from newsagent.contracts.config import TopicConfig
from newsagent.plugins.http import get_with_retry
from newsagent.plugins.provider import ProviderError, ProviderItem

log = structlog.get_logger(__name__)

GOOGLE_NEWS_GL = {"en": "US", "it": "IT"}
GOOGLE_NEWS_URL = "https://news.google.com/rss/search?q={q}&hl={lang}&gl={gl}&ceid={gl}:{lang}"


def _published(entry) -> datetime | None:
    t = entry.get("published_parsed") or entry.get("updated_parsed")
    if not t:
        return None
    try:
        return datetime(*t[:6], tzinfo=UTC)
    except (TypeError, ValueError):
        return None


def _entries(content: bytes, feed_url: str) -> list[ProviderItem]:
    parsed = feedparser.parse(content)
    items: list[ProviderItem] = []
    for e in parsed.entries:
        link = (e.get("link") or "").strip()
        title = (e.get("title") or "").strip()
        if not link or not title:
            continue
        items.append(
            ProviderItem(
                url=link,
                title=title,
                summary=(e.get("summary") or None),
                published_at=_published(e),
                payload={"feed": feed_url, "guid": e.get("id")},
            )
        )
    return items


class RssProvider:
    name: ClassVar[str] = "rss"

    def _feed_urls(self, topic: TopicConfig, params: dict) -> list[str]:
        urls: list[str] = list(params.get("feeds") or [])
        if params.get("google_news", False):
            for query in topic.queries:
                for lang in topic.languages:
                    gl = GOOGLE_NEWS_GL.get(lang)
                    if gl is None:
                        log.warning("google_news_language_unmapped", language=lang)
                        continue
                    urls.append(GOOGLE_NEWS_URL.format(q=quote(query, safe=""), lang=lang, gl=gl))
        return list(dict.fromkeys(urls))

    async def fetch(
        self, topic: TopicConfig, params: dict, http: httpx.AsyncClient
    ) -> list[ProviderItem]:
        feeds = self._feed_urls(topic, params)
        items: list[ProviderItem] = []
        failures = 0
        last_error: Exception | None = None
        for url in feeds:
            try:
                resp = await get_with_retry(http, url)
                items.extend(await asyncio.to_thread(_entries, resp.content, url))
            except ProviderError as e:
                failures += 1
                last_error = e
                log.warning("rss_feed_failed", feed=url, error=str(e))
        if feeds and failures == len(feeds):
            raise ProviderError(f"all {len(feeds)} RSS feeds failed: {last_error}")
        return items
