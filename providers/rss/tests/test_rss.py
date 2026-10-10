from pathlib import Path

import httpx
import pytest
import respx
import structlog
from newsagent.contracts.config import TopicConfig
from newsagent.plugins import http as http_mod
from newsagent.plugins.provider import ProviderError
from newsagent.providers.rss import RssProvider
from tenacity import wait_none

FIX = Path(__file__).parent / "fixtures"


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    # Other test modules configure structlog to write to a (later closed) captured stdout.
    structlog.reset_defaults()
    monkeypatch.setattr(http_mod, "_wait", wait_none())


def topic(**kw) -> TopicConfig:
    base = {
        "id": "t1",
        "tenant": "x",
        "description": "d",
        "queries": ["Federal Reserve"],
        "languages": ["en", "it"],
        "schedule": "*/15 * * * *",
        "alert_threshold": 0.8,
        "alerts_per_hour": 3,
        "digest_min_relevance": 0.5,
    }
    base.update(kw)
    return TopicConfig(**base)


def xml(name: str) -> httpx.Response:
    return httpx.Response(200, content=(FIX / name).read_bytes())


@respx.mock
async def test_parses_valid_feed():
    respx.get("https://example.com/feed.xml").mock(return_value=xml("valid.xml"))
    async with httpx.AsyncClient() as c:
        items = await RssProvider().fetch(topic(), {"feeds": ["https://example.com/feed.xml"]}, c)
    assert len(items) == 3
    first = items[0]
    assert first.title == "Fed holds rates steady"
    assert first.url == "https://example.com/a1"
    assert first.summary == "Policy unchanged."
    assert first.published_at is not None and first.published_at.utcoffset().total_seconds() == 0
    assert (first.published_at.year, first.published_at.hour) == (2025, 14)
    assert items[1].published_at.hour == 14  # +0200 normalised to UTC
    assert items[2].published_at is None
    assert first.payload == {"feed": "https://example.com/feed.xml", "guid": "guid-1"}


@respx.mock
async def test_atom_feed():
    respx.get("https://example.org/atom").mock(return_value=xml("atom.xml"))
    async with httpx.AsyncClient() as c:
        items = await RssProvider().fetch(topic(), {"feeds": ["https://example.org/atom"]}, c)
    assert [i.url for i in items] == ["https://example.org/e1", "https://example.org/e2"]
    assert items[0].published_at.hour == 10
    assert items[1].published_at.day == 7  # published_parsed wins over updated
    assert items[0].payload["guid"] == "urn:e1"


@respx.mock
async def test_malformed_entries_skipped():
    respx.get("https://example.com/m").mock(return_value=xml("malformed.xml"))
    async with httpx.AsyncClient() as c:
        items = await RssProvider().fetch(topic(), {"feeds": ["https://example.com/m"]}, c)
    assert [i.title for i in items] == ["Good one", "Good two"]
    assert items[0].published_at is None
    assert items[1].published_at is not None


@respx.mock
async def test_google_news_urls_built():
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        return xml("valid.xml")

    respx.get(url__startswith="https://news.google.com/rss/search").mock(side_effect=handler)
    async with httpx.AsyncClient() as c:
        await RssProvider().fetch(topic(), {"google_news": True}, c)
    assert seen == [
        "https://news.google.com/rss/search?q=Federal%20Reserve&hl=en&gl=US&ceid=US:en",
        "https://news.google.com/rss/search?q=Federal%20Reserve&hl=it&gl=IT&ceid=IT:it",
    ]


@respx.mock
async def test_google_news_unmapped_language_skipped():
    route = respx.get(url__startswith="https://news.google.com/rss/search").mock(
        return_value=xml("valid.xml")
    )
    async with httpx.AsyncClient() as c:
        await RssProvider().fetch(topic(languages=["en", "xx"]), {"google_news": True}, c)
    assert route.call_count == 1


@respx.mock
async def test_duplicate_feeds_fetched_once():
    route = respx.get("https://example.com/feed.xml").mock(return_value=xml("valid.xml"))
    async with httpx.AsyncClient() as c:
        items = await RssProvider().fetch(
            topic(), {"feeds": ["https://example.com/feed.xml"] * 2}, c
        )
    assert route.call_count == 1 and len(items) == 3


@respx.mock
async def test_one_feed_down_others_ok():
    respx.get("https://down.example.com/f").mock(return_value=httpx.Response(404))
    respx.get("https://example.com/feed.xml").mock(return_value=xml("valid.xml"))
    async with httpx.AsyncClient() as c:
        items = await RssProvider().fetch(
            topic(), {"feeds": ["https://down.example.com/f", "https://example.com/feed.xml"]}, c
        )
    assert len(items) == 3


@respx.mock
async def test_all_feeds_down_raises():
    respx.get("https://down.example.com/f").mock(return_value=httpx.Response(404))
    respx.get("https://down2.example.com/f").mock(return_value=httpx.Response(404))
    async with httpx.AsyncClient() as c:
        with pytest.raises(ProviderError):
            await RssProvider().fetch(
                topic(),
                {"feeds": ["https://down.example.com/f", "https://down2.example.com/f"]},
                c,
            )


async def test_no_feeds_returns_empty():
    async with httpx.AsyncClient() as c:
        assert await RssProvider().fetch(topic(), {}, c) == []
