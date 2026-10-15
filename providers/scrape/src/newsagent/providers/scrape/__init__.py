"""CSS-selector scraping of a list page (selectolax, lexbor backend).

Params: ``{list_url, item_selector, link_selector, title_selector, date_selector?,
date_format?, max_items: 50}``. Selectors for link/title/date are evaluated inside each item.

  * links are resolved with ``urljoin`` against ``list_url``; only http/https survive
    (``javascript:``, ``data:``, ``mailto:`` ... are dropped); duplicate URLs are collapsed;
  * the date is read from the ``datetime`` attribute when present, else from the element
    text, parsed with ``date_format`` (strptime) or dateutil; a missing/unparseable date gives
    ``published_at=None``. Dates are UTC-aware; a date without timezone is taken as UTC;
  * zero items is a valid result (source health is handled by ``record_source_fetch``);
  * fetching goes through PoliteFetcher; Redis is injected through the constructor.
"""

import re
from datetime import UTC, datetime
from typing import ClassVar
from urllib.parse import urljoin, urlsplit

import httpx
from dateutil import parser as dateparser
from newsagent.common.netguard import USER_AGENT
from newsagent.contracts.config import TopicConfig
from newsagent.plugins.polite import PoliteFetcher
from newsagent.plugins.provider import ProviderError, ProviderItem
from redis.asyncio import Redis
from selectolax.lexbor import LexborHTMLParser

DEFAULT_MAX_ITEMS = 50
RATE_PER_MIN = 6  # PoliteFetcher default: list pages are polled hourly or slower
MAX_ITEMS_LIMIT = 200
_SENTINEL_A = datetime(1001, 1, 1)
_SENTINEL_B = datetime(1002, 2, 2)
_WS = re.compile(r"\s+")


def _http_url(raw: str | None) -> str | None:
    if not raw:
        return None
    parts = urlsplit(raw)
    return raw if parts.scheme.lower() in ("http", "https") and parts.hostname else None


def parse_date(value: str | None, fmt: str | None) -> datetime | None:
    if not value or not value.strip():
        return None
    text = value.strip()
    try:
        if fmt:
            dt = datetime.strptime(text, fmt)
            if "%y" not in fmt and "%Y" not in fmt:
                return None  # strptime would silently default to 1900
        else:
            # Two distinct defaults: a field that differs from both was absent from the text.
            a = dateparser.parse(text, default=_SENTINEL_A)
            b = dateparser.parse(text, default=_SENTINEL_B)
            if a.year != b.year or a.month != b.month or a.day != b.day:
                return None  # partial date ("10 Oct"): never inherit today's year/month/day
            dt = a
    except (ValueError, OverflowError):
        return None
    return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)


def _selector(params: dict, key: str, *, required: bool) -> str | None:
    value = params.get(key)
    if value is None or value == "":
        if required:
            raise ProviderError(f"scrape: params.{key} is required")
        return None
    if not isinstance(value, str):
        raise ProviderError(f"scrape: params.{key} must be a string")
    return value


def _css(node, selector: str):
    try:
        return node.css_first(selector)
    except Exception as e:
        raise ProviderError(f"scrape: invalid CSS selector {selector!r}") from e


class ScrapeProvider:
    name: ClassVar[str] = "scrape"
    needs_redis: ClassVar[bool] = True  # PoliteFetcher: robots cache and per-domain rate limit

    def __init__(
        self,
        redis: Redis | None = None,
        user_agent: str = USER_AGENT,
        *,
        rate_per_min: float = RATE_PER_MIN,
    ) -> None:
        self._redis = redis
        self._ua = user_agent
        self._rate = rate_per_min

    async def fetch(
        self, topic: TopicConfig, params: dict, http: httpx.AsyncClient
    ) -> list[ProviderItem]:
        if self._redis is None:
            raise ProviderError("scrape: provider has no redis (PoliteFetcher unavailable)")
        list_url = _http_url(params.get("list_url"))
        if list_url is None:
            raise ProviderError("scrape: params.list_url must be an http(s) URL")
        item_sel = _selector(params, "item_selector", required=True)
        link_sel = _selector(params, "link_selector", required=True)
        title_sel = _selector(params, "title_selector", required=True)
        date_sel = _selector(params, "date_selector", required=False)
        date_fmt = _selector(params, "date_format", required=False)
        max_items = params.get("max_items", DEFAULT_MAX_ITEMS)
        if (
            isinstance(max_items, bool)
            or not isinstance(max_items, int)
            or not 0 < max_items <= MAX_ITEMS_LIMIT
        ):
            raise ProviderError(f"scrape: max_items must be in 1..{MAX_ITEMS_LIMIT}")

        polite = PoliteFetcher(http, self._redis, self._ua)
        try:
            resp = await polite.get(list_url, rate_per_min=self._rate)
        except TimeoutError as e:
            raise ProviderError(f"scrape: rate-limit wait exceeded for {list_url}") from e
        except httpx.HTTPError as e:
            raise ProviderError(f"scrape: fetch failed for {list_url}: {e!r}") from e
        if resp.status_code != 200:
            raise ProviderError(f"scrape: {list_url} returned HTTP {resp.status_code}")

        tree = LexborHTMLParser(resp.text)
        try:
            nodes = tree.css(item_sel)
        except Exception as e:
            raise ProviderError(f"scrape: invalid CSS selector {item_sel!r}") from e

        out: list[ProviderItem] = []
        seen: set[str] = set()
        for node in nodes:
            link_node = _css(node, link_sel)
            title_node = _css(node, title_sel)
            href = (link_node.attributes.get("href") if link_node else None) or ""
            url = _http_url(urljoin(list_url, href.strip())) if href.strip() else None
            title = _WS.sub(" ", title_node.text(strip=True)).strip() if title_node else ""
            if not url or not title or url in seen:
                continue
            published = None
            if date_sel:
                dn = _css(node, date_sel)
                if dn is not None:
                    raw = dn.attributes.get("datetime") or dn.text(strip=True)
                    published = parse_date(raw, date_fmt)
                    if published is None and date_fmt and dn.attributes.get("datetime"):
                        published = parse_date(dn.text(strip=True), date_fmt)
            seen.add(url)
            out.append(
                ProviderItem(
                    url=url,
                    title=title,
                    published_at=published,
                    payload={"list_url": list_url},
                )
            )
            if len(out) >= max_items:
                break
        return out
