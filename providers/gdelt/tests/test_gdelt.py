import json
from pathlib import Path

import httpx
import pytest
import respx
from newsagent.contracts.config import TopicConfig
from newsagent.plugins import http as http_mod
from newsagent.plugins.provider import ProviderError
from newsagent.providers.gdelt import GdeltProvider, build_query
from tenacity import wait_none

FIX = Path(__file__).parent / "fixtures"
ENDPOINT = "https://api.gdeltproject.org/api/v2/doc/doc"


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr(http_mod, "_wait", wait_none())


def topic(**kw) -> TopicConfig:
    base = {
        "id": "t1",
        "tenant": "x",
        "description": "d",
        "queries": ["Federal Reserve", "FOMC"],
        "languages": ["en", "it"],
        "schedule": "*/15 * * * *",
        "alert_threshold": 0.8,
        "alerts_per_hour": 3,
        "digest_min_relevance": 0.5,
    }
    base.update(kw)
    return TopicConfig(**base)


def test_build_query():
    q = build_query(["Federal Reserve", "FOMC"], ["en", "it"])
    assert q == '("Federal Reserve" OR FOMC) (sourcelang:english OR sourcelang:italian)'


def test_build_query_single_language_no_parens():
    assert build_query(["FOMC"], ["en"]) == "(FOMC) sourcelang:english"


def test_build_query_unknown_languages_skipped():
    assert build_query(["FOMC"], ["xx", "it"]) == "(FOMC) sourcelang:italian"
    assert build_query(["FOMC"], ["xx"]) == "(FOMC)"


@respx.mock
async def test_parses_artlist():
    route = respx.get(ENDPOINT).mock(
        return_value=httpx.Response(200, content=(FIX / "artlist.json").read_bytes())
    )
    async with httpx.AsyncClient() as c:
        items = await GdeltProvider().fetch(topic(), {}, c)
    assert [i.url for i in items] == [
        "https://www.reuters.example/fed-holds",
        "https://www.ilsole.example/bce-tassi",
        "https://bad.example/baddate",
    ]
    assert items[0].published_at.isoformat() == "2025-10-08T14:30:00+00:00"
    assert items[2].published_at is None
    assert items[0].payload["domain"] == "reuters.example"
    p = route.calls[0].request.url.params
    assert p["mode"] == "ArtList" and p["format"] == "json"
    assert p["maxrecords"] == "75" and p["sort"] == "DateDesc" and p["timespan"] == "1h"
    assert p["query"] == build_query(["Federal Reserve", "FOMC"], ["en", "it"])


@respx.mock
async def test_timespan_param():
    route = respx.get(ENDPOINT).mock(return_value=httpx.Response(200, json={}))
    async with httpx.AsyncClient() as c:
        await GdeltProvider().fetch(topic(), {"timespan": "6h"}, c)
    assert route.calls[0].request.url.params["timespan"] == "6h"


@respx.mock
async def test_non_json_raises_provider_error():
    body = "Your query was too short or too long. " * 20
    respx.get(ENDPOINT).mock(return_value=httpx.Response(200, text=body))
    async with httpx.AsyncClient() as c:
        with pytest.raises(ProviderError) as ei:
            await GdeltProvider().fetch(topic(), {}, c)
    assert body[:200] in str(ei.value)
    assert body[:201] not in str(ei.value)


@respx.mock
@pytest.mark.parametrize("body", [{"articles": []}, {}])
async def test_empty_articles_ok(body):
    respx.get(ENDPOINT).mock(return_value=httpx.Response(200, content=json.dumps(body)))
    async with httpx.AsyncClient() as c:
        assert await GdeltProvider().fetch(topic(), {}, c) == []


@respx.mock
@pytest.mark.parametrize("queries", [[], ["", "  "]])
async def test_empty_queries_raise_without_http_call(queries):
    route = respx.get(ENDPOINT).respond(200, json={"articles": []})
    async with httpx.AsyncClient() as client:
        with pytest.raises(ProviderError, match="non-empty queries"):
            await GdeltProvider().fetch(topic(queries=queries), {}, client)
    assert not route.called
