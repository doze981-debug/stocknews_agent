from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from newsagent.common.settings import get_settings
from newsagent.contracts.config import TopicConfig
from newsagent.plugins import http as http_mod
from newsagent.plugins.provider import ProviderError
from newsagent.providers.eurlex import EurLexProvider
from tenacity import wait_none

FIX = Path(__file__).parent / "fixtures"


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setattr(http_mod, "_wait", wait_none())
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


def client(calls=None, status=200) -> httpx.AsyncClient:
    def handler(req):
        if calls is not None:
            calls.append(str(req.url))
        return httpx.Response(status, content=(FIX / "oj.xml").read_bytes())

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def test_eurlex_parse():
    calls: list[str] = []
    items = await EurLexProvider().fetch(
        topic(), {"feeds": ["https://eur-lex.europa.eu/rss/oj-l.xml"]}, client(calls)
    )
    assert calls == ["https://eur-lex.europa.eu/rss/oj-l.xml"]
    assert [i.title[:20] for i in items][:2] == [
        "Commission Implement",
        "Directive (EU) 2024/",
    ]
    reg = items[0]
    assert reg.url.endswith("CELEX:32024R2700")
    assert reg.published_at == datetime(2024, 10, 9, 22, 0, tzinfo=UTC)
    assert items[1].published_at == datetime(2024, 10, 8, tzinfo=UTC)
    assert all(i.published_at is not None for i in items)  # undated item dropped
    assert all(i.url.startswith("https://") for i in items)  # javascript: link dropped
    assert reg.payload["celex"] == "32024R2700"


async def test_eurlex_accepts_url_param_and_dedups():
    items = await EurLexProvider().fetch(
        topic(), {"url": "https://eur-lex.europa.eu/rss/oj-l.xml"}, client()
    )
    assert len(items) == 2
    both = await EurLexProvider().fetch(
        topic(), {"feeds": ["https://a.example/x", "https://b.example/y"]}, client()
    )
    assert len(both) == 2  # same acts from two feeds are deduplicated by URL


async def test_eurlex_requires_feed():
    with pytest.raises(ProviderError):
        await EurLexProvider().fetch(topic(), {}, client())
    with pytest.raises(ProviderError):
        await EurLexProvider().fetch(topic(), {"feeds": ["ftp://x/y"]}, client())


async def test_eurlex_http_error():
    with pytest.raises(ProviderError):
        await EurLexProvider().fetch(topic(), {"url": "https://a.example/x"}, client(status=404))


def test_eurlex_partial_dates_dropped():
    from newsagent.providers.eurlex import parse_feed

    def item(n, date):
        return (
            f"<item><title>Act {n}</title><link>https://eur-lex.europa.eu/{n}</link>"
            f"<pubDate>{date}</pubDate></item>"
        )

    feed = (
        '<?xml version="1.0"?><rss version="2.0"><channel><title>OJ</title>'
        + item(1, "2026")
        + item(2, "2026-10")
        + item(3, "10 Oct")
        + item(4, "Fri, 09 Oct 2026 22:00:00 GMT")
        + "</channel></rss>"
    ).encode()
    items = parse_feed(feed)
    assert [(i.title, i.published_at) for i in items] == [
        ("Act 4", datetime(2026, 10, 9, 22, 0, tzinfo=UTC))
    ]
