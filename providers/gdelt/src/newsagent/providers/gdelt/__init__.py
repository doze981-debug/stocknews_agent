"""GDELT DOC 2.0 API provider (ArtList mode)."""

import json
from datetime import UTC, datetime
from typing import ClassVar

import httpx
import structlog
from newsagent.contracts.config import TopicConfig
from newsagent.plugins.http import get_with_retry
from newsagent.plugins.provider import ProviderError, ProviderItem

log = structlog.get_logger(__name__)

ENDPOINT = "https://api.gdeltproject.org/api/v2/doc/doc"
LANGUAGES = {"en": "english", "it": "italian"}
MAX_RECORDS = 75
SEENDATE_FORMAT = "%Y%m%dT%H%M%SZ"


def _token(query: str) -> str:
    query = query.strip()
    return f'"{query}"' if any(ch.isspace() for ch in query) else query


def build_query(queries: list[str], languages: list[str]) -> str:
    terms = " OR ".join(_token(q) for q in queries if q.strip())
    out = f"({terms})"
    langs = [f"sourcelang:{LANGUAGES[lang]}" for lang in languages if lang in LANGUAGES]
    if len(langs) == 1:
        out += f" {langs[0]}"
    elif langs:
        out += f" ({' OR '.join(langs)})"
    return out


def _seen(value) -> datetime | None:
    try:
        return datetime.strptime(value, SEENDATE_FORMAT).replace(tzinfo=UTC)
    except (TypeError, ValueError):
        return None


class GdeltProvider:
    name: ClassVar[str] = "gdelt"

    async def fetch(
        self, topic: TopicConfig, params: dict, http: httpx.AsyncClient
    ) -> list[ProviderItem]:
        if not any(q.strip() for q in topic.queries):
            raise ProviderError("gdelt requires non-empty queries")
        query = {
            "query": build_query(topic.queries, topic.languages),
            "mode": "ArtList",
            "format": "json",
            "maxrecords": MAX_RECORDS,
            "sort": "DateDesc",
            "timespan": params.get("timespan", "1h"),
        }
        resp = await get_with_retry(http, ENDPOINT, params=query)
        try:
            data = json.loads(resp.content)
        except ValueError as e:
            raise ProviderError(f"GDELT returned non-JSON: {resp.text[:200]}") from e
        if not isinstance(data, dict):
            raise ProviderError(f"GDELT returned unexpected JSON: {resp.text[:200]}")
        items: list[ProviderItem] = []
        for art in data.get("articles") or []:
            url, title = art.get("url"), (art.get("title") or "").strip()
            if not url or not title:
                continue
            items.append(
                ProviderItem(
                    url=url, title=title, published_at=_seen(art.get("seendate")), payload=art
                )
            )
        return items
