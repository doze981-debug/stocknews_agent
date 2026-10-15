import gzip
from datetime import UTC, datetime
from pathlib import Path

import fakeredis.aioredis
import httpx
import pytest
from newsagent.contracts.config import TopicConfig
from newsagent.plugins.provider import Disallowed, ProviderError
from newsagent.providers.sitemap import SitemapProvider

FIX = Path(__file__).parent / "fixtures"
NOW = datetime(2024, 10, 10, 12, 0, tzinfo=UTC)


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


def client(routes: dict[str, bytes], calls: list[str] | None = None, robots: str = ""):
    def handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if calls is not None:
            calls.append(url)
        if req.url.path == "/robots.txt":
            return httpx.Response(200, text=robots)
        if url in routes:
            return httpx.Response(200, content=routes[url])
        return httpx.Response(404)

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def provider(redis):
    return SitemapProvider(redis=redis, now=lambda: NOW, rate_per_min=60000)


async def test_sitemap_news_ns(redis):
    http = client({"https://news.example.com/sitemap-news.xml": (FIX / "news.xml").read_bytes()})
    items = await provider(redis).fetch(
        topic(), {"url": "https://news.example.com/sitemap-news.xml"}, http
    )
    by_title = {i.title: i for i in items}
    assert set(by_title) == {"ECB holds rates steady", "Naive date is UTC"}  # old + js dropped
    ecb = by_title["ECB holds rates steady"]
    assert ecb.url == "https://news.example.com/2024/10/10/ecb-holds-rates"
    assert ecb.published_at == datetime(2024, 10, 10, 7, 30, tzinfo=UTC)
    assert ecb.published_at.utcoffset().total_seconds() == 0
    assert by_title["Naive date is UTC"].published_at == datetime(2024, 10, 10, tzinfo=UTC)
    assert ecb.payload["publication"] == "Example Times"
    assert items[0].title == "ECB holds rates steady"  # newest first


async def test_sitemap_lastmod_fallback(redis):
    http = client({"https://www.example.org/sitemap.xml": (FIX / "lastmod.xml").read_bytes()})
    items = await provider(redis).fetch(
        topic(), {"url": "https://www.example.org/sitemap.xml", "max_age_h": 24}, http
    )
    assert [i.url for i in items] == ["https://www.example.org/press/central-bank-outlook-2024"]
    assert items[0].title == "central bank outlook 2024"  # derived from the URL slug
    assert items[0].published_at == datetime(2024, 10, 10, 6, 0, tzinfo=UTC)


async def test_sitemap_max_age_default_48h(redis):
    body = (
        b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        b"<url><loc>https://a.example.org/x/in</loc><lastmod>2024-10-08T13:00:00Z</lastmod></url>"
        b"<url><loc>https://a.example.org/x/out</loc><lastmod>2024-10-08T11:00:00Z</lastmod></url>"
        b"</urlset>"
    )
    http = client({"https://a.example.org/s.xml": body})
    items = await provider(redis).fetch(topic(), {"url": "https://a.example.org/s.xml"}, http)
    assert [i.url for i in items] == ["https://a.example.org/x/in"]


async def test_sitemap_max_200(redis):
    urls = "".join(
        f"<url><loc>https://a.example.org/p/{i}</loc><lastmod>2024-10-10T11:00:00Z</lastmod></url>"
        for i in range(250)
    )
    body = f'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">{urls}</urlset>'
    http = client({"https://a.example.org/s.xml": body.encode()})
    items = await provider(redis).fetch(topic(), {"url": "https://a.example.org/s.xml"}, http)
    assert len(items) == 200


async def test_sitemap_xxe_blocked(redis):
    http = client({"https://www.example.org/sitemap.xml": (FIX / "xxe.xml").read_bytes()})
    with pytest.raises(ProviderError, match="XML"):
        await provider(redis).fetch(topic(), {"url": "https://www.example.org/sitemap.xml"}, http)


async def test_sitemap_billion_laughs_blocked(redis):
    body = (
        b'<?xml version="1.0"?><!DOCTYPE l [<!ENTITY a "aaaa"><!ENTITY b "&a;&a;&a;&a;">]>'
        b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"><url><loc>&b;</loc></url></urlset>'
    )
    http = client({"https://www.example.org/s.xml": body})
    with pytest.raises(ProviderError):
        await provider(redis).fetch(topic(), {"url": "https://www.example.org/s.xml"}, http)


async def test_sitemap_index_follows_same_host_max_children(redis):
    child = (
        b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        b"<url><loc>https://www.example.org/n/%d</loc><lastmod>2024-10-10T10:00:00Z</lastmod></url>"
        b"</urlset>"
    )
    routes = {"https://www.example.org/index.xml": (FIX / "index.xml").read_bytes()}
    for i in (1, 3, 4):
        routes[f"https://www.example.org/sm/{i}.xml"] = child % i
    routes["https://evil.example.net/sm/2.xml"] = child % 2
    calls: list[str] = []
    http = client(routes, calls)
    p = SitemapProvider(redis=redis, now=lambda: NOW, max_children=2, rate_per_min=60000)
    items = await p.fetch(topic(), {"url": "https://www.example.org/index.xml"}, http)
    assert sorted(i.url for i in items) == [
        "https://www.example.org/n/1",
        "https://www.example.org/n/3",
    ]
    assert not any("evil.example.net" in c for c in calls)
    assert not any(c.endswith("/sm/4.xml") for c in calls)


async def test_sitemap_gzip_ok_and_bomb_rejected(redis):
    plain = (FIX / "lastmod.xml").read_bytes()
    http = client({"https://www.example.org/s.xml.gz": gzip.compress(plain)})
    items = await provider(redis).fetch(
        topic(), {"url": "https://www.example.org/s.xml.gz", "max_age_h": 24}, http
    )
    assert len(items) == 1
    bomb = gzip.compress(b"<urlset>" + b" " * (11 * 1024 * 1024) + b"</urlset>")
    assert len(bomb) < 100_000
    http = client({"https://www.example.org/b.xml.gz": bomb})
    with pytest.raises(ProviderError, match="too large"):
        await provider(redis).fetch(topic(), {"url": "https://www.example.org/b.xml.gz"}, http)


async def test_sitemap_respects_robots(redis):
    http = client(
        {"https://www.example.org/sitemap.xml": (FIX / "lastmod.xml").read_bytes()},
        robots="User-agent: *\nDisallow: /sitemap.xml\n",
    )
    with pytest.raises(Disallowed, match="robots"):
        await provider(redis).fetch(topic(), {"url": "https://www.example.org/sitemap.xml"}, http)


async def test_sitemap_bad_params_and_missing_redis(redis):
    http = client({})
    with pytest.raises(ProviderError):
        await provider(redis).fetch(topic(), {}, http)
    with pytest.raises(ProviderError):
        await provider(redis).fetch(topic(), {"url": "ftp://x.example.org/s.xml"}, http)
    with pytest.raises(ProviderError):
        await provider(redis).fetch(
            topic(), {"url": "https://x.example.org/s", "max_age_h": 0}, http
        )
    with pytest.raises(ProviderError, match="redis"):
        await SitemapProvider().fetch(topic(), {"url": "https://x.example.org/s.xml"}, http)


async def test_sitemap_http_error(redis):
    with pytest.raises(ProviderError, match="404"):
        await provider(redis).fetch(
            topic(), {"url": "https://x.example.org/missing.xml"}, client({})
        )


async def test_sitemap_external_dtd_rejected(redis):
    body = (
        b'<?xml version="1.0"?><!DOCTYPE urlset SYSTEM "http://evil.example.net/x.dtd">'
        b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"></urlset>'
    )
    http = client({"https://www.example.org/s.xml": body})
    with pytest.raises(ProviderError, match="forbidden"):
        await provider(redis).fetch(topic(), {"url": "https://www.example.org/s.xml"}, http)


async def test_sitemap_payload_source_reflects_date_used(redis):
    body = (
        b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"'
        b' xmlns:news="http://www.google.com/schemas/sitemap-news/0.9">'
        b"<url><loc>https://a.example.org/x/with-news</loc>"
        b"<news:news><news:publication_date>2024-10-10T10:00:00Z</news:publication_date>"
        b"<news:title>T</news:title></news:news></url>"
        b"<url><loc>https://a.example.org/x/news-no-date</loc><lastmod>2024-10-10T09:00:00Z</lastmod>"
        b"<news:news><news:title>U</news:title></news:news></url>"
        b"<url><loc>https://a.example.org/x/plain</loc><lastmod>2024-10-10T08:00:00Z</lastmod></url>"
        b"</urlset>"
    )
    http = client({"https://a.example.org/s.xml": body})
    items = await provider(redis).fetch(topic(), {"url": "https://a.example.org/s.xml"}, http)
    assert {i.title: i.payload["source"] for i in items} == {
        "T": "news",
        "U": "lastmod",
        "plain": "lastmod",
    }


def _index_routes(fail: set[int]):
    child = (
        b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        b"<url><loc>https://www.example.org/n/%d</loc><lastmod>2024-10-10T10:00:00Z</lastmod></url>"
        b"</urlset>"
    )
    routes = {
        "https://www.example.org/index.xml": b'<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        + b"".join(
            b"<sitemap><loc>https://www.example.org/sm/%d.xml</loc></sitemap>" % i
            for i in (1, 2, 3)
        )
        + b"</sitemapindex>"
    }
    for i in (1, 2, 3):
        routes[f"https://www.example.org/sm/{i}.xml"] = b"<broken" if i in fail else child % i
    return routes


async def test_sitemap_index_failing_child_skipped(redis):
    http = client(_index_routes({2}))
    items = await provider(redis).fetch(topic(), {"url": "https://www.example.org/index.xml"}, http)
    assert sorted(i.url for i in items) == [
        "https://www.example.org/n/1",
        "https://www.example.org/n/3",
    ]


async def test_sitemap_index_all_children_fail(redis):
    http = client(_index_routes({1, 2, 3}))
    with pytest.raises(ProviderError, match="all 3 child"):
        await provider(redis).fetch(topic(), {"url": "https://www.example.org/index.xml"}, http)


async def test_sitemap_partial_lastmod_is_not_dated_today(redis):
    body = (
        b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        b"<url><loc>https://a.example.org/x/year</loc><lastmod>2024</lastmod></url>"
        b"<url><loc>https://a.example.org/x/month</loc><lastmod>2024-10</lastmod></url>"
        b"<url><loc>https://a.example.org/x/noyear</loc><lastmod>10 Oct</lastmod></url>"
        b"<url><loc>https://a.example.org/x/full</loc><lastmod>2024-10-10</lastmod></url>"
        b"</urlset>"
    )
    http = client({"https://a.example.org/s.xml": body})
    items = await provider(redis).fetch(topic(), {"url": "https://a.example.org/s.xml"}, http)
    assert [i.url for i in items] == ["https://a.example.org/x/full"]


async def test_sitemap_index_all_children_forbidden_is_permanent_disallow(redis):
    routes = {"https://www.example.org/index.xml": (FIX / "index.xml").read_bytes()}
    http = client(routes, robots="User-agent: *\nDisallow: /sm/\n")
    p = SitemapProvider(redis=redis, now=lambda: NOW, max_children=2, rate_per_min=60000)
    with pytest.raises(Disallowed, match="all 2 child sitemaps failed") as exc:
        await p.fetch(topic(), {"url": "https://www.example.org/index.xml"}, http)
    assert exc.value.temporary is False
