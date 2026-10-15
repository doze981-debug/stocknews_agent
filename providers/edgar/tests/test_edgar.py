import json
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from fakeredis import FakeAsyncRedis
from newsagent.common.settings import get_settings
from newsagent.contracts.config import TopicConfig
from newsagent.plugins.provider import Disallowed, ProviderError
from newsagent.providers.edgar import EdgarProvider, archives_url

FIX = Path(__file__).parent / "fixtures"
UA = "Acme Research admin@example.com"
NOW = datetime(2024, 10, 11, 12, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _env(monkeypatch):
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


def client(calls: list[httpx.Request], robots: str | None = None) -> httpx.AsyncClient:
    robots_txt = robots if robots is not None else (FIX / "robots.txt").read_text()

    def handler(req: httpx.Request) -> httpx.Response:
        calls.append(req)
        path = req.url.path
        if path == "/robots.txt":
            return httpx.Response(200, text=robots_txt)
        if path.endswith("company_tickers.json"):
            return httpx.Response(200, content=(FIX / "company_tickers.json").read_bytes())
        if path == "/submissions/CIK0000320193.json":
            return httpx.Response(200, content=(FIX / "submissions_aapl.json").read_bytes())
        if path == "/submissions/CIK0000789019.json":
            return httpx.Response(200, content=(FIX / "submissions_msft.json").read_bytes())
        if path == "/submissions/CIK0000999999.json":
            return httpx.Response(404)
        if path.startswith("/submissions/CIK"):  # any other company: nothing filed recently
            empty = {
                "cik": "1318605",
                "name": "Tesla",
                "filings": {"recent": {"accessionNumber": [], "form": [], "filingDate": []}},
            }
            return httpx.Response(200, json=empty)
        if path.endswith("xbrlrss.all.xml"):
            return httpx.Response(200, content=(FIX / "xbrlrss.xml").read_bytes())
        return httpx.Response(404)

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def provider(redis=None) -> EdgarProvider:
    return EdgarProvider(redis=redis or FakeAsyncRedis(decode_responses=True), now=lambda: NOW)


def data_calls(calls):
    return [c for c in calls if c.url.path != "/robots.txt"]


async def test_edgar_requires_user_agent(monkeypatch):
    monkeypatch.setenv("SEC_USER_AGENT", "  ")
    get_settings.cache_clear()
    calls: list[httpx.Request] = []
    with pytest.raises(ProviderError, match="SEC_USER_AGENT"):
        await provider().fetch(topic(), {"ciks": [320193]}, client(calls))
    assert calls == []


async def test_edgar_sends_declared_user_agent_on_every_request():
    calls: list[httpx.Request] = []
    await provider().fetch(topic(), {"tickers": ["MSFT"]}, client(calls))
    assert len(calls) >= 3  # robots (x2 hosts) + tickers + submissions
    assert all(c.headers["user-agent"] == UA for c in calls)


async def test_edgar_robots_disallow_is_honoured():
    calls: list[httpx.Request] = []
    robots = "User-agent: *\nDisallow: /submissions/\n"
    with pytest.raises(Disallowed):
        await provider().fetch(topic(), {"ciks": [320193]}, client(calls, robots))
    assert data_calls(calls) == []
    # robots.txt is fetched per host (data.sec.gov here)
    assert [str(c.url) for c in calls if c.url.path == "/robots.txt"] == [
        "https://data.sec.gov/robots.txt"
    ]
    # the old cgi-bin Atom endpoint is disallowed by the (realistic) fixture robots as well
    redis = FakeAsyncRedis(decode_responses=True)
    robots = "User-agent: *\nDisallow: /Archives/edgar/\n"
    with pytest.raises(Disallowed):
        await provider(redis).fetch(topic(), {}, client([], robots))


async def test_edgar_submissions_form_and_date_filter():
    calls: list[httpx.Request] = []
    items = await provider().fetch(topic(), {"ciks": ["0000320193"]}, client(calls))
    # 8-K/A (not asked for), 2023 10-K and 2024-10-01 10-Q (older than 72 h) are dropped;
    # the last 8-K has no acceptance time and falls back to filingDate (2024-10-09 > cutoff).
    assert [i.payload["form"] for i in items] == ["8-K", "8-K"]
    first = items[0]
    assert first.published_at == datetime(2024, 10, 10, 20, 5, 12, tzinfo=UTC)
    assert first.payload == {"form": "8-K", "cik": 320193, "company": "Apple Inc."}
    assert items[1].published_at == datetime(2024, 10, 9, tzinfo=UTC)
    wide = await provider().fetch(
        topic(), {"ciks": [320193], "forms": ["10-Q", "10-K"], "max_age_h": 24 * 90}, client([])
    )
    assert [i.payload["form"] for i in wide] == ["10-Q"]  # the 2023 10-K is beyond 90 days


def test_archives_url_construction():
    assert archives_url(320193, "0000320193-24-000123") == (
        "https://www.sec.gov/Archives/edgar/data/320193/000032019324000123/"
        "0000320193-24-000123-index.htm"
    )


async def test_edgar_submissions_url_and_item_url():
    calls: list[httpx.Request] = []
    items = await provider().fetch(topic(), {"ciks": [320193]}, client(calls))
    assert [str(c.url) for c in data_calls(calls)] == [
        "https://data.sec.gov/submissions/CIK0000320193.json"
    ]
    assert items[0].url == archives_url(320193, "0000320193-24-000123")


async def test_edgar_ciks_and_tickers_union():
    items = await provider().fetch(
        topic(),
        {"forms": ["8-K", "10-Q"], "ciks": ["0000789019"], "tickers": ["aapl"]},
        client([]),
    )
    assert {i.payload["cik"] for i in items} == {789019, 320193}


async def test_edgar_unknown_ticker_yields_nothing():
    calls: list[httpx.Request] = []
    assert await provider().fetch(topic(), {"tickers": ["ZZZZ"]}, client(calls)) == []
    assert not [c for c in calls if "submissions" in c.url.path]


async def test_ticker_to_cik_cache():
    redis = FakeAsyncRedis(decode_responses=True)
    calls: list[httpx.Request] = []
    p = provider(redis)
    await p.fetch(topic(), {"tickers": ["MSFT"]}, client(calls))
    await p.fetch(topic(), {"tickers": ["TSLA"]}, client(calls))
    maps = [c for c in calls if c.url.path.endswith("company_tickers.json")]
    assert len(maps) == 1  # second call served from the Redis cache
    assert 0 < await redis.ttl("edgar:company_tickers") <= 86400
    assert json.loads(await redis.get("edgar:company_tickers"))["TSLA"] == 1318605


async def test_edgar_firehose_mode_filters_form_and_date():
    calls: list[httpx.Request] = []
    items = await provider().fetch(topic(), {}, client(calls))
    assert [str(c.url) for c in data_calls(calls)] == [
        "https://www.sec.gov/Archives/edgar/xbrlrss.all.xml"
    ]
    assert len(items) == 1  # 8-K/A not requested, 2024-01-01 10-K too old
    assert items[0].payload == {"form": "10-Q", "cik": 320193, "company": "Apple Inc."}
    assert items[0].published_at == datetime(2024, 10, 10, 20, 5, 12, tzinfo=UTC)


async def test_edgar_rejects_bad_params():
    for bad in (
        {"forms": "8-K"},
        {"ciks": ["abc"]},
        {"tickers": [1]},
        {"max_age_h": 0},
        {"feed_url": "https://evil.example/x.xml"},
    ):
        with pytest.raises(ProviderError):
            await provider().fetch(topic(), bad, client([]))


async def test_edgar_robots_fetched_per_host():
    calls: list[httpx.Request] = []
    await provider().fetch(topic(), {"tickers": ["AAPL"]}, client(calls))
    robots = sorted(str(c.url) for c in calls if c.url.path == "/robots.txt")
    assert robots == ["https://data.sec.gov/robots.txt", "https://www.sec.gov/robots.txt"]


async def test_edgar_uses_strict_shared_bucket(monkeypatch):
    from newsagent.common.ratelimit import TokenBucket

    acquired = []
    real = TokenBucket.acquire

    async def spy(self, *a, **kw):
        acquired.append((self._key, self._burst, self._rate))
        return await real(self, *a, **kw)

    monkeypatch.setattr(TokenBucket, "acquire", spy)
    redis = FakeAsyncRedis(decode_responses=True)
    calls: list[httpx.Request] = []
    await provider(redis).fetch(topic(), {"tickers": ["AAPL", "MSFT"]}, client(calls))
    edgar = [a for a in acquired if a[0] == "ratelimit:edgar"]
    assert len(edgar) == len(data_calls(calls)) == 3  # tickers + two submissions
    assert all(burst == 1 and rate / 60 <= 10 for _, burst, rate in edgar)
    assert await redis.exists("ratelimit:edgar")


async def test_edgar_watchlist_skips_failing_cik():
    items = await provider().fetch(topic(), {"ciks": [999999, 320193]}, client([]))
    assert {i.payload["cik"] for i in items} == {320193}


async def test_edgar_watchlist_raises_when_every_cik_fails():
    with pytest.raises(ProviderError, match="all 1 companies failed"):
        await provider().fetch(topic(), {"ciks": [999999]}, client([]))
