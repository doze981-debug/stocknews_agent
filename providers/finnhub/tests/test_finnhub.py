import json
from datetime import UTC, date, datetime
from pathlib import Path

import httpx
import pytest
import respx
from newsagent.common.settings import get_settings
from newsagent.contracts.config import TopicConfig
from newsagent.plugins import http as http_mod
from newsagent.plugins.provider import ProviderError
from newsagent.providers.finnhub import FinnhubProvider
from tenacity import wait_none

FIX = Path(__file__).parent / "fixtures"
BASE = "https://finnhub.io/api/v1"
TOKEN = "sekrit-token-123"


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setattr(http_mod, "_wait", wait_none())
    monkeypatch.setenv("FINNHUB_API_KEY", TOKEN)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def topic(**kw) -> TopicConfig:
    base = {
        "id": "t1",
        "tenant": "x",
        "description": "d",
        "queries": ["fed"],
        "languages": ["en"],
        "entities": ["AAPL", "MSFT"],
        "schedule": "*/15 * * * *",
        "alert_threshold": 0.8,
        "alerts_per_hour": 3,
        "digest_min_relevance": 0.5,
    }
    base.update(kw)
    return TopicConfig(**base)


def fixture(name: str) -> httpx.Response:
    return httpx.Response(200, content=(FIX / name).read_bytes())


@respx.mock
async def test_general_news():
    route = respx.get(f"{BASE}/news").mock(return_value=fixture("general.json"))
    async with httpx.AsyncClient() as c:
        items = await FinnhubProvider().fetch(topic(), {}, c)
    assert [i.url for i in items] == ["https://example.com/fed", "https://example.com/undated"]
    assert items[0].title == "Fed holds rates steady"
    assert items[0].summary == "Policy unchanged."
    assert items[0].published_at == datetime.fromtimestamp(1759933800, UTC)
    assert items[1].published_at is None
    assert items[0].payload["id"] == 7001 and "token" not in items[0].payload
    p = route.calls[0].request.url.params
    assert p["category"] == "general" and p["token"] == TOKEN


@respx.mock
async def test_category_param():
    route = respx.get(f"{BASE}/news").mock(return_value=httpx.Response(200, json=[]))
    async with httpx.AsyncClient() as c:
        await FinnhubProvider().fetch(topic(), {"category": "forex"}, c)
    assert route.calls[0].request.url.params["category"] == "forex"


@respx.mock
async def test_company_news_per_entity():
    general = respx.get(f"{BASE}/news").mock(return_value=httpx.Response(200, json=[]))
    company = respx.get(f"{BASE}/company-news").mock(return_value=fixture("company.json"))
    provider = FinnhubProvider(today=lambda: date(2025, 10, 8))
    async with httpx.AsyncClient() as c:
        items = await provider.fetch(topic(), {"company_news": True}, c)
    assert general.call_count == 1 and company.call_count == 2
    got = [
        (r.request.url.params["symbol"], r.request.url.params["from"], r.request.url.params["to"])
        for r in company.calls
    ]
    assert got == [("AAPL", "2025-10-06", "2025-10-08"), ("MSFT", "2025-10-06", "2025-10-08")]
    # same URL returned for both symbols: deduplicated across the whole fetch
    assert [i.url for i in items] == ["https://example.com/aapl-chip"]


async def test_missing_key(monkeypatch):
    monkeypatch.setenv("FINNHUB_API_KEY", "")
    get_settings.cache_clear()
    async with httpx.AsyncClient() as c:
        with pytest.raises(ProviderError, match="FINNHUB_API_KEY missing"):
            await FinnhubProvider().fetch(topic(), {}, c)


@respx.mock
async def test_token_not_in_error():
    respx.get(f"{BASE}/news").mock(return_value=httpx.Response(401, json={"error": "bad"}))
    async with httpx.AsyncClient() as c:
        with pytest.raises(ProviderError) as ei:
            await FinnhubProvider().fetch(topic(), {}, c)
    assert "401" in str(ei.value)
    assert TOKEN not in str(ei.value)
    assert TOKEN not in json.dumps(repr(ei.value))
