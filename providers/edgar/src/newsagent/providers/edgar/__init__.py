"""SEC EDGAR "current filings" provider (Atom feed, one request per form type).

Params: ``{forms: ["8-K", "10-Q", "10-K"], ciks: [...], tickers: [...]}``.
``ciks``/``tickers`` are optional; when either is given only filings of those companies are
kept (an unknown ticker contributes nothing, so a filter that resolves to no CIK yields no items).
Tickers are resolved through ``company_tickers.json``, cached 24 h in Redis.

SEC fair-access policy:
  * ``SEC_USER_AGENT`` ("Company Name admin@example.com") is mandatory; empty -> ProviderError.
  * At most 10 req/s: a shared Redis TokenBucket (540/min, burst 5) gates every request.
  * Not fetched through PoliteFetcher: it would honour the robots.txt of www.sec.gov, which
    disallows ``/cgi-bin/`` for generic crawlers, while the SEC documents this feed for
    declared-UA programmatic access.

Items are keyed on the filing index page; ``published_at`` is the feed ``updated`` timestamp
converted to UTC. Amendments (``8-K/A``) are separate form types and only returned when asked for.
"""

import json
import re
from datetime import UTC, datetime
from typing import ClassVar

import feedparser
import httpx
import structlog
from newsagent.common.ratelimit import TokenBucket
from newsagent.common.settings import get_settings
from newsagent.contracts.config import TopicConfig
from newsagent.plugins.http import get_with_retry
from newsagent.plugins.provider import ProviderError, ProviderItem
from redis.asyncio import Redis

log = structlog.get_logger(__name__)

FEED_URL = "https://www.sec.gov/cgi-bin/browse-edgar"
TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
TICKERS_CACHE_KEY = "edgar:company_tickers"
TICKERS_TTL_S = 24 * 3600
DEFAULT_FORMS = ["8-K", "10-Q", "10-K"]
MAX_FORMS = 10
MAX_ITEMS = 300
RATE_PER_MIN = 540  # 9 req/s, under the SEC limit of 10
BURST = 5
_TITLE = re.compile(r"^(?P<form>.+?) - (?P<company>.+) \((?P<cik>\d{1,10})\) \([^)]*\)\s*$")
_FORM = re.compile(r"^[A-Za-z0-9][A-Za-z0-9./ -]{0,19}$")
_TICKER = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,9}$")


def _str_list(params: dict, key: str) -> list:
    value = params.get(key)
    if value is None:
        return []
    if not isinstance(value, list):
        raise ProviderError(f"edgar: params.{key} must be a list")
    return value


def _cik(raw) -> int:
    text = str(raw).strip()
    if isinstance(raw, bool) or not text.isdigit() or int(text) <= 0 or len(text) > 10:
        raise ProviderError(f"edgar: invalid CIK {raw!r}")
    return int(text)


def parse_feed(content: bytes) -> list[ProviderItem]:
    items: list[ProviderItem] = []
    for e in feedparser.parse(content).entries:
        m = _TITLE.match((e.get("title") or "").strip())
        link = e.get("link")
        term = next((t.get("term") for t in e.get("tags", []) if t.get("term")), None)
        if not m or not link or not link.startswith("https://"):
            continue
        updated = e.get("updated_parsed")
        items.append(
            ProviderItem(
                url=link,
                title=f"{m['form']} - {m['company']}",
                published_at=datetime(*updated[:6], tzinfo=UTC) if updated else None,
                payload={
                    "form": term or m["form"],
                    "cik": int(m["cik"]),
                    "company": m["company"],
                },
            )
        )
    return items


class EdgarProvider:
    name: ClassVar[str] = "edgar"
    needs_redis: ClassVar[bool] = True  # ticker cache and the shared rate limit

    def __init__(self, redis: Redis | None = None) -> None:
        self._redis = redis
        self._bucket: TokenBucket | None = None  # built lazily: needs a live Redis client

    async def _get(self, http: httpx.AsyncClient, ua: str, url: str, **kw) -> httpx.Response:
        if self._redis is not None:
            if self._bucket is None:
                self._bucket = TokenBucket(self._redis, "ratelimit:edgar", RATE_PER_MIN, BURST)
            try:
                await self._bucket.acquire()
            except TimeoutError as e:
                raise ProviderError("edgar: rate-limit wait exceeded") from e
        return await get_with_retry(http, url, headers={"User-Agent": ua}, **kw)

    async def _ticker_map(self, http: httpx.AsyncClient, ua: str) -> dict[str, int]:
        if self._redis is not None:
            cached = await self._redis.get(TICKERS_CACHE_KEY)
            if cached:
                return json.loads(cached)
        resp = await self._get(http, ua, TICKERS_URL)
        try:
            data = resp.json()
            mapping = {
                str(v["ticker"]).upper(): int(v["cik_str"])
                for v in (data.values() if isinstance(data, dict) else [])
            }
        except (ValueError, KeyError, TypeError) as e:
            raise ProviderError("edgar: company_tickers.json has an unexpected format") from e
        if not mapping:
            raise ProviderError("edgar: company_tickers.json is empty")
        if self._redis is not None:
            await self._redis.set(TICKERS_CACHE_KEY, json.dumps(mapping), ex=TICKERS_TTL_S)
        return mapping

    async def fetch(
        self, topic: TopicConfig, params: dict, http: httpx.AsyncClient
    ) -> list[ProviderItem]:
        ua = (get_settings().sec_user_agent or "").strip()
        if not ua:
            raise ProviderError(
                "edgar: SEC_USER_AGENT is not set (SEC requires 'Company Name admin@example.com')"
            )
        forms = _str_list(params, "forms") or DEFAULT_FORMS
        if len(forms) > MAX_FORMS or not all(isinstance(f, str) and _FORM.match(f) for f in forms):
            raise ProviderError("edgar: params.forms must be form-type strings")
        ciks = {_cik(c) for c in _str_list(params, "ciks")}
        tickers = _str_list(params, "tickers")
        if not all(isinstance(t, str) and _TICKER.match(t.strip().upper()) for t in tickers):
            raise ProviderError("edgar: params.tickers must be ticker strings")
        filtered = bool(ciks or tickers)
        if tickers:
            mapping = await self._ticker_map(http, ua)
            for t in tickers:
                cik = mapping.get(t.strip().upper())
                if cik is None:
                    log.warning("edgar_unknown_ticker", ticker=t)
                else:
                    ciks.add(cik)
        if filtered and not ciks:
            return []

        by_url: dict[str, ProviderItem] = {}
        for form in dict.fromkeys(forms):
            resp = await self._get(
                http,
                ua,
                FEED_URL,
                params={"action": "getcurrent", "type": form, "output": "atom", "count": 100},
            )
            for item in parse_feed(resp.content):
                if item.payload["form"] != form:  # the SEC `type` filter is a prefix match
                    continue
                if filtered and item.payload["cik"] not in ciks:
                    continue
                by_url.setdefault(item.url, item)
        epoch = datetime.min.replace(tzinfo=UTC)
        out = sorted(by_url.values(), key=lambda i: i.published_at or epoch, reverse=True)
        return out[:MAX_ITEMS]
