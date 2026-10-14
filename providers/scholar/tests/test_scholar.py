from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from newsagent.common.settings import get_settings
from newsagent.contracts.config import TopicConfig
from newsagent.plugins import http as http_mod
from newsagent.plugins.provider import ProviderError
from newsagent.providers.scholar import ScholarProvider
from tenacity import wait_none

FIX = Path(__file__).parent / "fixtures"
NOW = datetime(2024, 10, 10, 12, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setattr(http_mod, "_wait", wait_none())
    monkeypatch.delenv("CROSSREF_MAILTO", raising=False)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def topic(**kw) -> TopicConfig:
    base = {
        "id": "t1",
        "tenant": "x",
        "description": "d",
        "queries": ["volatility forecasting"],
        "languages": ["en"],
        "schedule": "*/15 * * * *",
        "alert_threshold": 0.8,
        "alerts_per_hour": 3,
        "digest_min_relevance": 0.5,
    }
    base.update(kw)
    return TopicConfig(**base)


def client(calls: list[httpx.Request] | None = None, **overrides) -> httpx.AsyncClient:
    bodies = {
        "export.arxiv.org": ("application/atom+xml", (FIX / "arxiv.xml").read_bytes()),
        "api.openalex.org": ("application/json", (FIX / "openalex.json").read_bytes()),
        "api.crossref.org": ("application/json", (FIX / "crossref.json").read_bytes()),
    }
    bodies.update(overrides)

    def handler(req: httpx.Request) -> httpx.Response:
        if calls is not None:
            calls.append(req)
        ctype, body = bodies[req.url.host]
        return httpx.Response(200, content=body, headers={"content-type": ctype})

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def provider() -> ScholarProvider:
    return ScholarProvider(now=lambda: NOW)


async def test_arxiv_parse():
    calls: list[httpx.Request] = []
    async with client(calls) as c:
        items = await provider().fetch(
            topic(), {"mode": "catalog", "backend": "arxiv", "category": "q-fin"}, c
        )
    assert len(calls) == 1
    q = calls[0].url.params
    assert "cat:q-fin.*" in q["search_query"]
    assert q["sortBy"] == "submittedDate"
    first, second, third = items
    assert first.url == "https://doi.org/10.1000/xyz.2024.55"
    assert first.title == "Volatility Forecasting with Transformers"
    assert first.summary == "We study realized volatility forecasting using transformer models."
    assert first.published_at == datetime(2024, 10, 2, 17, 59, 59, tzinfo=UTC)
    assert first.payload["id"] == "arxiv:2410.01234"
    assert first.payload["authors"] == ["Jane Doe", "John Roe"]
    assert first.payload["venue"] == "J. Fin. Data 5 (2024)"
    assert second.url == "https://arxiv.org/abs/2410.05555"
    assert second.payload["venue"] == "arXiv"
    assert third.published_at is None and third.summary is None


async def test_openalex_abstract_rebuild():
    async with client() as c:
        items = await provider().fetch(
            topic(), {"mode": "catalog", "backend": "openalex", "query": "v"}, c
        )
    first = items[0]
    assert first.summary == "We study volatility forecasting; realized volatility is hard."
    assert first.url == "https://doi.org/10.1000/xyz.2024.55"
    assert first.published_at == datetime(2024, 10, 2, tzinfo=UTC)
    assert first.payload["id"] == "openalex:W111"
    assert first.payload["venue"] == "Journal of Financial Data"
    assert first.payload["authors"] == ["Jane Doe", "John Roe"]
    # no DOI + arXiv landing page -> unversioned arXiv abs URL
    assert items[1].url == "https://arxiv.org/abs/2410.05555"
    assert items[1].summary is None
    # no DOI, no arXiv -> openalex id URL; missing date tolerated
    assert items[2].url == "https://openalex.org/W333"
    assert items[2].published_at is None


async def test_openalex_request_params():
    calls: list[httpx.Request] = []
    async with client(calls) as c:
        await provider().fetch(
            topic(), {"mode": "catalog", "backend": "openalex", "query": "vol"}, c
        )
    q = calls[0].url.params
    assert q["search"] == "vol" and q["per_page"] == "25"
    assert q["filter"] == "from_publication_date:2024-10-03"


async def test_crossref_parse():
    calls: list[httpx.Request] = []
    async with client(calls) as c:
        items = await provider().fetch(
            topic(), {"mode": "catalog", "backend": "crossref", "query": "vol"}, c
        )
    q = calls[0].url.params
    assert q["rows"] == "25" and q["filter"] == "from-pub-date:2024-10-03"
    assert "mailto" not in q
    assert [i.url for i in items] == [
        "https://doi.org/10.1000/xyz.2024.55",
        "https://doi.org/10.2000/abc",
        "https://doi.org/10.3000/nodate",
    ]
    first = items[0]
    assert first.summary == "We study realized volatility & forecasting."
    assert first.published_at == datetime(2024, 10, 2, tzinfo=UTC)
    assert first.payload["authors"] == ["Jane Doe", "ACME Lab"]
    assert first.payload["venue"] == "Journal of Financial Data"
    assert first.payload["id"] == "doi:10.1000/xyz.2024.55"
    assert items[1].published_at == datetime(2024, 9, 1, tzinfo=UTC)
    assert items[1].summary is None and items[1].payload["venue"] is None
    assert items[2].published_at is None


async def test_crossref_mailto(monkeypatch):
    monkeypatch.setenv("CROSSREF_MAILTO", "ops@example.com")
    get_settings.cache_clear()
    calls: list[httpx.Request] = []
    async with client(calls) as c:
        await provider().fetch(topic(), {"mode": "catalog", "backend": "crossref", "query": "x"}, c)
    assert calls[0].url.params["mailto"] == "ops@example.com"


async def test_doi_canonical_same_across_backends():
    async with client() as c:
        a = await provider().fetch(
            topic(), {"mode": "catalog", "backend": "arxiv", "category": "q-fin"}, c
        )
        o = await provider().fetch(
            topic(), {"mode": "catalog", "backend": "openalex", "query": "v"}, c
        )
        r = await provider().fetch(
            topic(), {"mode": "catalog", "backend": "crossref", "query": "v"}, c
        )
    assert a[0].url == o[0].url == r[0].url == "https://doi.org/10.1000/xyz.2024.55"


async def test_no_doi_uses_arxiv_abs():
    async with client() as c:
        items = await provider().fetch(
            topic(), {"mode": "catalog", "backend": "arxiv", "category": "q-fin"}, c
        )
    assert items[1].url == "https://arxiv.org/abs/2410.05555"


async def test_query_mode_limits_queries_to_3_and_dedupes():
    calls: list[httpx.Request] = []
    t = topic(queries=["a one", "b two", "c three", "d four", "e five"])
    async with client(calls) as c:
        items = await provider().fetch(t, {"mode": "query"}, c)
    hosts = [r.url.host for r in calls]
    assert hosts.count("export.arxiv.org") == 3 and hosts.count("api.openalex.org") == 3
    assert "api.crossref.org" not in hosts
    assert all(r.url.params.get("max_results", "25") == "25" for r in calls)
    arxiv_q = [r.url.params["search_query"] for r in calls if r.url.host == "export.arxiv.org"]
    assert "a one" in arxiv_q[0] and "c three" in arxiv_q[2]
    assert "submittedDate:[202410031200 TO 202410101200]" in arxiv_q[0]
    urls = [i.url for i in items]
    assert len(urls) == len(set(urls))
    assert "https://doi.org/10.1000/xyz.2024.55" in urls


async def test_doi_normalisation_variants():
    xml = (
        (FIX / "arxiv.xml")
        .read_bytes()
        .replace(
            b"<arxiv:doi>10.1000/XYZ.2024.55</arxiv:doi>",
            b"<arxiv:doi>https://doi.org/10.1000/XYZ.2024.55</arxiv:doi>",
        )
    )
    async with client(**{"export.arxiv.org": ("application/atom+xml", xml)}) as c:
        items = await provider().fetch(
            topic(), {"mode": "catalog", "backend": "arxiv", "category": "q-fin"}, c
        )
    assert items[0].url == "https://doi.org/10.1000/xyz.2024.55"


async def test_summary_truncated_to_2000():
    xml = (
        (FIX / "arxiv.xml")
        .read_bytes()
        .replace(b"An abstract for a paper that has no DOI.", b"x" * 5000)
    )
    async with client(**{"export.arxiv.org": ("application/atom+xml", xml)}) as c:
        items = await provider().fetch(
            topic(), {"mode": "catalog", "backend": "arxiv", "category": "q-fin"}, c
        )
    assert len(items[1].summary) == 2000


async def test_invalid_params_raise():
    async with client() as c:
        with pytest.raises(ProviderError):
            await provider().fetch(topic(), {"mode": "bogus"}, c)
        with pytest.raises(ProviderError):
            await provider().fetch(topic(), {"mode": "catalog", "backend": "nope"}, c)
        with pytest.raises(ProviderError):
            await provider().fetch(topic(), {"mode": "catalog", "backend": "arxiv"}, c)
        with pytest.raises(ProviderError):
            await provider().fetch(topic(queries=[]), {"mode": "query"}, c)
