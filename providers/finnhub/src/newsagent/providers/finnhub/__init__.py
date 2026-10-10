"""Finnhub market news provider (general and per-company news)."""

from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from typing import ClassVar

import httpx
from newsagent.common.settings import get_settings
from newsagent.contracts.config import TopicConfig
from newsagent.plugins.http import get_with_retry
from newsagent.plugins.provider import ProviderError, ProviderItem

BASE_URL = "https://finnhub.io/api/v1"
COMPANY_NEWS_DAYS = 2


def _today() -> date:
    return datetime.now(UTC).date()


def _published(ts) -> datetime | None:
    if not ts:
        return None
    try:
        return datetime.fromtimestamp(int(ts), UTC)
    except (TypeError, ValueError, OverflowError, OSError):
        return None


class FinnhubProvider:
    name: ClassVar[str] = "finnhub"

    def __init__(self, today: Callable[[], date] = _today) -> None:
        self._today = today

    async def _get(self, http: httpx.AsyncClient, path: str, token: str, **query) -> list[dict]:
        # Token goes in params (not the URL string) so error messages never include it.
        resp = await get_with_retry(http, f"{BASE_URL}/{path}", params={**query, "token": token})
        try:
            data = resp.json()
        except ValueError as e:
            raise ProviderError(f"Finnhub /{path} returned non-JSON") from e
        if not isinstance(data, list):
            raise ProviderError(f"Finnhub /{path} returned unexpected payload")
        return data

    async def fetch(
        self, topic: TopicConfig, params: dict, http: httpx.AsyncClient
    ) -> list[ProviderItem]:
        token = get_settings().finnhub_api_key
        if not token:
            raise ProviderError("FINNHUB_API_KEY missing")
        batches = [await self._get(http, "news", token, category=params.get("category", "general"))]
        if params.get("company_news"):
            to = self._today()
            frm = to - timedelta(days=COMPANY_NEWS_DAYS)
            for symbol in topic.entities:
                batches.append(
                    await self._get(
                        http,
                        "company-news",
                        token,
                        symbol=symbol,
                        **{"from": frm.isoformat(), "to": to.isoformat()},
                    )
                )
        items: list[ProviderItem] = []
        seen: set[str] = set()
        for raw in (r for batch in batches for r in batch):
            url, title = raw.get("url"), (raw.get("headline") or "").strip()
            if not url or not title or url in seen:
                continue
            seen.add(url)
            items.append(
                ProviderItem(
                    url=url,
                    title=title,
                    summary=raw.get("summary") or None,
                    published_at=_published(raw.get("datetime")),
                    payload=raw,
                )
            )
        return items
