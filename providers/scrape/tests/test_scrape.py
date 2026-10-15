from datetime import UTC, datetime
from pathlib import Path

import fakeredis.aioredis
import httpx
import pytest
from newsagent.contracts.config import TopicConfig
from newsagent.plugins.provider import Disallowed, ProviderError
from newsagent.providers.scrape import ScrapeProvider

FIX = Path(__file__).parent / "fixtures"
LIST_URL = "https://news.example.com/section/markets/"
PARAMS = {
    "list_url": LIST_URL,
    "item_selector": "ul.news li.item",
    "link_selector": "a.t",
    "title_selector": "a.t",
}


@pytest.fixture
def redis():
    return fakeredis.aioredis.FakeRedis(decode_responses=True)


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


def client(html: bytes | None = None, robots: str = ""):
    html = (FIX / "list.html").read_bytes() if html is None else html

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/robots.txt":
            return httpx.Response(200, text=robots)
        return httpx.Response(200, content=html)

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def test_scrape_selectors_relative_links(redis):
    items = await ScrapeProvider(redis=redis, rate_per_min=60000).fetch(
        topic(), dict(PARAMS), client()
    )
    assert [i.url for i in items] == [
        "https://news.example.com/2024/10/ecb-decision",
        "https://news.example.com/section/markets/story-2.html",
        "https://other.example.com/x",
        "https://news.example.com/dup",
    ]
    assert items[0].title == "ECB decision"  # whitespace collapsed
    assert all(i.url.startswith(("http://", "https://")) for i in items)  # js:/data: dropped


async def test_scrape_dates(redis):
    params = dict(PARAMS, date_selector="time, span.d")
    items = await ScrapeProvider(redis=redis, rate_per_min=60000).fetch(topic(), params, client())
    assert items[0].published_at == datetime(2024, 10, 10, 6, 0, tzinfo=UTC)  # datetime attr
    assert items[1].published_at == datetime(
        2024, 10, 10, 7, 15, tzinfo=UTC
    )  # dateutil, naive->UTC
    assert items[2].published_at is None


async def test_scrape_date_format(redis):
    params = dict(PARAMS, date_selector="span.d", date_format="%d/%m/%Y %H:%M")
    items = await ScrapeProvider(redis=redis, rate_per_min=60000).fetch(topic(), params, client())
    assert items[1].published_at == datetime(2024, 10, 10, 7, 15, tzinfo=UTC)


async def test_scrape_missing_date(redis):
    params = dict(PARAMS, date_selector="span.nope")
    items = await ScrapeProvider(redis=redis, rate_per_min=60000).fetch(topic(), params, client())
    assert items and all(i.published_at is None for i in items)
    # unparseable text also yields None, not an error
    html = b'<div class="i"><a href="/a">A</a><b class="d">not a date</b></div>'
    p = {
        **PARAMS,
        "item_selector": ".i",
        "link_selector": "a",
        "title_selector": "a",
        "date_selector": ".d",
    }
    items = await ScrapeProvider(redis=redis, rate_per_min=60000).fetch(topic(), p, client(html))
    assert items[0].published_at is None


async def test_scrape_max_items_and_zero_items_ok(redis):
    items = await ScrapeProvider(redis=redis, rate_per_min=60000).fetch(
        topic(), dict(PARAMS, max_items=2), client()
    )
    assert len(items) == 2
    items = await ScrapeProvider(redis=redis, rate_per_min=60000).fetch(
        topic(), dict(PARAMS), client(b"<html></html>")
    )
    assert items == []


async def test_scrape_respects_robots(redis):
    http = client(robots="User-agent: *\nDisallow: /section/\n")
    with pytest.raises(Disallowed, match="robots"):
        await ScrapeProvider(redis=redis, rate_per_min=60000).fetch(topic(), dict(PARAMS), http)


async def test_scrape_bad_params(redis):
    p = ScrapeProvider(redis=redis, rate_per_min=60000)
    for bad in (
        {k: v for k, v in PARAMS.items() if k != "title_selector"},
        dict(PARAMS, list_url="ftp://x.example.org/"),
        dict(PARAMS, item_selector="li[["),
        dict(PARAMS, max_items=0),
    ):
        with pytest.raises(ProviderError):
            await p.fetch(topic(), bad, client())
    with pytest.raises(ProviderError, match="redis"):
        await ScrapeProvider().fetch(topic(), dict(PARAMS), client())


async def test_scrape_partial_date_is_none(redis):
    html = (
        b'<div class="i"><a href="/a">A</a><b class="d">10 Oct</b></div>'
        b'<div class="i"><a href="/b">B</a><b class="d">Oct 2024</b></div>'
        b'<div class="i"><a href="/c">C</a><b class="d">10 Oct 2024</b></div>'
    )
    p = {
        **PARAMS,
        "item_selector": ".i",
        "link_selector": "a",
        "title_selector": "a",
        "date_selector": ".d",
    }
    items = await ScrapeProvider(redis=redis, rate_per_min=60000).fetch(topic(), p, client(html))
    assert [i.published_at for i in items] == [None, None, datetime(2024, 10, 10, tzinfo=UTC)]
    # a format without a year is also partial
    p["date_format"] = "%d %b"
    items = await ScrapeProvider(redis=redis, rate_per_min=60000).fetch(topic(), p, client(html))
    assert items[0].published_at is None
