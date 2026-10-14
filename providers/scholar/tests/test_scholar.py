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


SLEEPS: list[float] = []


async def _fake_sleep(s: float) -> None:
    SLEEPS.append(s)


def provider() -> ScholarProvider:
    SLEEPS.clear()
    return ScholarProvider(now=lambda: NOW, sleep=_fake_sleep, monotonic=lambda: 100.0)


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


async def test_query_is_sanitized_to_single_phrase():
    calls: list[httpx.Request] = []
    evil = 'x" OR all:"y\\") AND (cat:z'
    async with client(calls) as c:
        await provider().fetch(topic(queries=[evil]), {"mode": "query"}, c)
    sq = next(r for r in calls if r.url.host == "export.arxiv.org").url.params["search_query"]
    phrase = sq.split(" AND submittedDate")[0]
    assert phrase.startswith('all:"') and phrase.endswith('"')
    assert phrase.count('"') == 2 and "\\" not in phrase


async def test_invalid_category_rejected():
    async with client() as c:
        with pytest.raises(ProviderError):
            await provider().fetch(
                topic(), {"mode": "catalog", "backend": "arxiv", "category": "q-fin OR all:x"}, c
            )


async def test_arxiv_summary_keeps_angle_brackets():
    xml = (
        (FIX / "arxiv.xml")
        .read_bytes()
        .replace(
            b"An abstract for a paper that has no DOI.",
            b"We show x &lt; 5 and y &gt; 3 hold.",
        )
    )
    async with client(**{"export.arxiv.org": ("application/atom+xml", xml)}) as c:
        items = await provider().fetch(
            topic(), {"mode": "catalog", "backend": "arxiv", "category": "q-fin"}, c
        )
    assert items[1].summary == "We show x < 5 and y > 3 hold."


async def test_crossref_drops_abstract_title():
    body = b'{"message":{"items":[{"DOI":"10.1/a","title":["T"],' + (
        b'"abstract":"<jats:title>Abstract</jats:title><jats:p>Body text.</jats:p>"}]}}'
    )
    async with client(**{"api.crossref.org": ("application/json", body)}) as c:
        items = await provider().fetch(
            topic(), {"mode": "catalog", "backend": "crossref", "query": "q"}, c
        )
    assert items[0].summary == "Body text."


def test_date_converts_non_utc_to_utc():
    from newsagent.providers.scholar import _date

    assert _date("2024-10-02T23:30:00+02:00") == datetime(2024, 10, 2, 21, 30, tzinfo=UTC)
    assert _date("2024-10-02T23:30:00+02:00").utcoffset().total_seconds() == 0


def test_rebuild_skips_non_int_positions():
    from newsagent.providers.scholar import _rebuild_abstract

    assert _rebuild_abstract({"a": [0, "x", None], "b": [1]}) == "a b"


@pytest.mark.parametrize("days", ["abc", None, -1, 0, True, [1]])
async def test_bad_days_raises_provider_error(days):
    async with client() as c:
        with pytest.raises(ProviderError):
            await provider().fetch(topic(), {"mode": "query", "days": days}, c)


async def test_days_override():
    calls: list[httpx.Request] = []
    async with client(calls) as c:
        await provider().fetch(
            topic(), {"mode": "catalog", "backend": "openalex", "query": "v", "days": 2}, c
        )
    assert calls[0].url.params["filter"] == "from_publication_date:2024-10-08"


async def test_partial_backend_failure_in_query_mode():
    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.host == "export.arxiv.org":
            return httpx.Response(400)
        return httpx.Response(200, content=(FIX / "openalex.json").read_bytes())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        items = await provider().fetch(topic(), {"mode": "query"}, c)
    assert len(items) == 3

    def all_fail(req: httpx.Request) -> httpx.Response:
        return httpx.Response(400)

    async with httpx.AsyncClient(transport=httpx.MockTransport(all_fail)) as c:
        with pytest.raises(ProviderError):
            await provider().fetch(topic(), {"mode": "query"}, c)


async def test_arxiv_calls_are_spaced():
    async with client() as c:
        p = provider()
        await p.fetch(topic(queries=["a", "b", "c"]), {"mode": "query"}, c)
    assert SLEEPS == [3.0, 3.0]


async def test_arxiv_gate_spans_consecutive_fetches():
    clock = [100.0]

    async def sleep(s: float) -> None:
        SLEEPS.append(s)
        clock[0] += s

    SLEEPS.clear()
    p = ScholarProvider(now=lambda: NOW, sleep=sleep, monotonic=lambda: clock[0])
    params = {"mode": "catalog", "backend": "arxiv", "category": "q-fin"}
    async with client() as c:
        await p.fetch(topic(), params, c)
        assert SLEEPS == []
        clock[0] += 1.0  # 1 s elapsed between the two fetches
        await p.fetch(topic(), params, c)
        assert SLEEPS == [2.0]
        clock[0] += 10.0
        await p.fetch(topic(), params, c)
    assert SLEEPS == [2.0]


def test_date_overflow_is_none():
    from newsagent.providers.scholar import _date

    assert _date("0001-01-01T00:00:00+01:00") is None


def test_rebuild_skips_scalar_positions():
    from newsagent.providers.scholar import _rebuild_abstract

    assert _rebuild_abstract({"a": 3, "b": [0], "c": "1"}) == "b"


async def test_arxiv_title_keeps_angle_brackets():
    xml = (
        (FIX / "arxiv.xml")
        .read_bytes()
        .replace(b"Portfolio Risk Without a DOI", b"f(x) &lt; g(x) and h(x) &gt; 0")
    )
    async with client(**{"export.arxiv.org": ("application/atom+xml", xml)}) as c:
        items = await provider().fetch(
            topic(), {"mode": "catalog", "backend": "arxiv", "category": "q-fin"}, c
        )
    assert items[1].title == "f(x) < g(x) and h(x) > 0"
