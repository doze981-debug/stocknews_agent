import json
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from fakeredis import FakeAsyncRedis
from newsagent.common.settings import get_settings
from newsagent.contracts.config import TopicConfig
from newsagent.plugins import http as http_mod
from newsagent.plugins.provider import ProviderError
from newsagent.providers.edgar import EdgarProvider
from tenacity import wait_none

FIX = Path(__file__).parent / "fixtures"
UA = "Acme Research admin@example.com"


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setattr(http_mod, "_wait", wait_none())
    monkeypatch.setenv("SEC_USER_AGENT", UA)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def topic() -> TopicConfig:
    return TopicConfig(
        id="t1",
        tenant="x",
        description="d",
        queries=["q"],
        languages=["en"],
        schedule="*/15 * * * *",
        alert_threshold=0.8,
        alerts_per_hour=3,
        digest_min_relevance=0.5,
    )


def client(calls: list[httpx.Request]) -> httpx.AsyncClient:
    def handler(req: httpx.Request) -> httpx.Response:
        calls.append(req)
        if req.url.path.endswith("company_tickers.json"):
            return httpx.Response(200, content=(FIX / "company_tickers.json").read_bytes())
        form = req.url.params.get("type")
        name = {"8-K": "current_8k.xml", "10-Q": "current_10q.xml"}.get(form)
        if name is None:
            return httpx.Response(200, content=b'<feed xmlns="http://www.w3.org/2005/Atom"/>')
        return httpx.Response(200, content=(FIX / name).read_bytes())

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def provider(redis=None) -> EdgarProvider:

    return EdgarProvider(redis=redis or FakeAsyncRedis(decode_responses=True))


async def test_edgar_requires_user_agent(monkeypatch):
    monkeypatch.setenv("SEC_USER_AGENT", "  ")
    get_settings.cache_clear()
    calls: list[httpx.Request] = []
    with pytest.raises(ProviderError, match="SEC_USER_AGENT"):
        await provider().fetch(topic(), {}, client(calls))
    assert calls == []


async def test_edgar_sends_declared_user_agent():
    calls: list[httpx.Request] = []
    await provider().fetch(topic(), {"forms": ["10-Q"]}, client(calls))
    assert calls and all(c.headers["user-agent"] == UA for c in calls)


async def test_edgar_form_filter():
    calls: list[httpx.Request] = []
    items = await provider().fetch(topic(), {"forms": ["8-K", "10-Q"]}, client(calls))
    assert sorted(c.url.params["type"] for c in calls) == ["10-Q", "8-K"]
    assert all(c.url.params["action"] == "getcurrent" for c in calls)
    assert all(c.url.params["output"] == "atom" for c in calls)
    forms = {i.payload["form"] for i in items}
    assert forms == {"8-K", "10-Q"}  # the 8-K/A amendment is not an exact match
    aapl = next(i for i in items if i.payload["cik"] == 320193)
    assert aapl.url.endswith("0000320193-24-000123-index.htm")
    assert aapl.payload["company"] == "Apple Inc."
    assert aapl.published_at == datetime(2024, 10, 10, 20, 5, 12, tzinfo=UTC)
    assert items == sorted(items, key=lambda i: i.published_at, reverse=True)


async def test_edgar_default_forms():
    calls: list[httpx.Request] = []
    await provider().fetch(topic(), {}, client(calls))
    assert sorted(c.url.params["type"] for c in calls) == ["10-K", "10-Q", "8-K"]


async def test_edgar_ciks_and_tickers_filter():
    calls: list[httpx.Request] = []
    items = await provider().fetch(
        topic(), {"forms": ["8-K"], "ciks": ["0000789019"], "tickers": ["aapl"]}, client(calls)
    )
    assert {i.payload["cik"] for i in items} == {789019, 320193}
    only_msft = await provider().fetch(topic(), {"forms": ["8-K"], "ciks": [789019]}, client([]))
    assert {i.payload["cik"] for i in only_msft} == {789019}


async def test_edgar_unknown_ticker_yields_nothing():
    items = await provider().fetch(topic(), {"tickers": ["ZZZZ"]}, client([]))
    assert items == []


async def test_ticker_to_cik_cache():
    redis = FakeAsyncRedis(decode_responses=True)
    calls: list[httpx.Request] = []
    p = provider(redis)
    await p.fetch(topic(), {"forms": ["8-K"], "tickers": ["MSFT"]}, client(calls))
    await p.fetch(topic(), {"forms": ["8-K"], "tickers": ["TSLA"]}, client(calls))
    maps = [c for c in calls if c.url.path.endswith("company_tickers.json")]
    assert len(maps) == 1  # second call served from the Redis cache
    assert 0 < await redis.ttl("edgar:company_tickers") <= 86400
    assert json.loads(await redis.get("edgar:company_tickers"))["TSLA"] == 1318605


async def test_edgar_rejects_bad_params():
    for bad in ({"forms": "8-K"}, {"ciks": ["abc"]}, {"tickers": [1]}):
        with pytest.raises(ProviderError):
            await provider().fetch(topic(), bad, client([]))
