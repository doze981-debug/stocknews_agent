from datetime import date

import httpx
import pytest
from newsagent.api.standalone import create_standalone_app
from newsagent.api.stock_research import (
    StockDiscussRequest,
    StockReportRequest,
    StockResearchEngine,
    _call_llm,
    _parse_rss_items,
    _score_headline_sentiment,
    normalize_ticker,
)
from newsagent.common.settings import Settings
from newsagent.fundamentals import MarketDataAdapter, ResearchClient
from newsagent.mcp import server as mcp_server


def _p(val, start, end, filed, fp="FY", form="10-K"):
    return {
        "val": val,
        "start": start,
        "end": end,
        "filed": filed,
        "form": form,
        "fy": int(end[:4]),
        "fp": fp,
        "accn": f"ACC-{end}",
    }


def _fake_edgar() -> ResearchClient:
    client = ResearchClient(offline=True)
    payload = {
        "cik": 320193,
        "entityName": "Apple Inc.",
        "facts": {
            "us-gaap": {
                "Revenues": {
                    "units": {
                        "USD": [
                            _p(380_000_000_000, "2023-10-01", "2024-09-30", "2024-11-01", "FY", "10-K"),
                            _p(400_000_000_000, "2024-10-01", "2025-09-30", "2025-11-01", "FY", "10-K"),
                            _p(95_000_000_000, "2024-10-01", "2024-12-28", "2025-02-01", "Q1", "10-Q"),
                            _p(98_000_000_000, "2024-12-29", "2025-03-29", "2025-05-01", "Q2", "10-Q"),
                            _p(100_000_000_000, "2025-03-30", "2025-06-28", "2025-08-01", "Q3", "10-Q"),
                            _p(107_000_000_000, "2025-06-29", "2025-09-27", "2025-11-01", "Q4", "10-Q"),
                        ]
                    }
                },
                "NetIncomeLoss": {
                    "units": {
                        "USD": [
                            _p(90_000_000_000, "2023-10-01", "2024-09-30", "2024-11-01", "FY", "10-K"),
                            _p(100_000_000_000, "2024-10-01", "2025-09-30", "2025-11-01", "FY", "10-K"),
                        ]
                    }
                },
                "Assets": {
                    "units": {
                        "USD": [
                            _p(350_000_000_000, None, "2024-09-30", "2024-11-01", "FY", "10-K"),
                            _p(370_000_000_000, None, "2025-09-30", "2025-11-01", "FY", "10-K"),
                        ]
                    }
                },
                "StockholdersEquity": {
                    "units": {
                        "USD": [
                            _p(60_000_000_000, None, "2024-09-30", "2024-11-01", "FY", "10-K"),
                            _p(70_000_000_000, None, "2025-09-30", "2025-11-01", "FY", "10-K"),
                        ]
                    }
                },
            }
        },
    }
    client.companyfacts = lambda ticker: payload  # type: ignore[method-assign]
    return client


def _fake_market_adapter() -> MarketDataAdapter:
    def handler(request: httpx.Request) -> httpx.Response:
        if "finance.yahoo.com" in str(request.url):
            closes = [180.0 + i * 0.2 for i in range(260)]
            return httpx.Response(
                200,
                json={
                    "chart": {
                        "result": [
                            {
                                "meta": {
                                    "regularMarketPrice": closes[-1],
                                    "chartPreviousClose": closes[-2],
                                    "currency": "USD",
                                    "longName": "Apple Inc.",
                                },
                                "indicators": {"quote": [{"close": closes}]},
                            }
                        ]
                    }
                },
            )
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return MarketDataAdapter(finnhub_api_key="", client=http_client)


def test_normalize_ticker():
    assert normalize_ticker(" aapl ") == "AAPL"
    assert normalize_ticker("brk.b") == "BRK.B"
    with pytest.raises(ValueError):
        normalize_ticker("AAPL; DROP TABLE")


@pytest.mark.asyncio
async def test_generate_report_and_discuss():
    settings = Settings(env="dev", llm_mock_response="Analisi sintetica Apple.")
    engine = StockResearchEngine(
        engine=None,
        settings=settings,
        edgar_client=_fake_edgar(),
        market_adapter=_fake_market_adapter(),
    )

    report = await engine.generate_report(
        "AAPL",
        StockReportRequest(as_of=date(2025, 12, 1), include_live_news=False, use_llm=True),
    )
    assert report["ticker"] == "AAPL"
    assert report["company"] == "Apple Inc."
    assert report["fundamentals"]["error"] is None
    assert report["fundamentals"]["ttm"]["metrics"]["revenue"]["value"] == 400_000_000_000
    assert report["fundamentals"]["factors"]["factors"]["growth"]["revenue_yoy"] == pytest.approx(
        400 / 380 - 1
    )
    assert report["synthesis"]["llm_enhanced"] is True
    assert "Analisi sintetica Apple." in report["synthesis"]["narrative_analysis"]

    disc = await engine.discuss(
        "AAPL",
        StockDiscussRequest(
            question="Approfondisci il bilancio e i trimestri",
            as_of=date(2025, 12, 1),
            expand_scope="auto",
        ),
    )
    assert disc["expanded_scope"] == "fundamentals"
    assert disc["llm_available"] is True
    assert len(disc["suggested_followups"]) == 3


@pytest.mark.asyncio
async def test_mcp_stock_tools_registered():
    tools = await mcp_server.mcp.list_tools()
    names = {t.name for t in tools}
    assert {"stock_report", "stock_fundamentals", "stock_discuss"}.issubset(names)


@pytest.mark.asyncio
async def test_call_llm_ollama_and_lmstudio(monkeypatch):
    seen_urls: list[str] = []

    class _FakeAsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def post(self, url, **kwargs):
            seen_urls.append(url)
            if url.endswith("/api/chat"):
                return httpx.Response(
                    200,
                    json={"message": {"content": "Risposta Ollama"}},
                    request=httpx.Request("POST", url),
                )
            return httpx.Response(
                200,
                json={"choices": [{"message": {"content": "Risposta LM Studio"}}]},
                request=httpx.Request("POST", url),
            )

    monkeypatch.setattr("newsagent.api.stock_research.httpx.AsyncClient", _FakeAsyncClient)
    cfg = Settings(env="dev")

    out_ollama = await _call_llm(cfg, "ciao", model_override="ollama/llama3.2")
    assert out_ollama == "Risposta Ollama"
    assert seen_urls[-1] == "http://127.0.0.1:11434/api/chat"

    out_lms = await _call_llm(cfg, "ciao", model_override="lmstudio/qwen2.5-7b-instruct")
    assert out_lms == "Risposta LM Studio"
    assert seen_urls[-1] == "http://127.0.0.1:1234/v1/chat/completions"


@pytest.mark.asyncio
async def test_standalone_fastapi_app():
    settings = Settings(env="dev", llm_mock_response="Sintesi standalone.")
    stock_engine = StockResearchEngine(
        engine=None,
        settings=settings,
        edgar_client=_fake_edgar(),
        market_adapter=_fake_market_adapter(),
    )
    app = create_standalone_app(settings, stock_engine=stock_engine)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        h = await client.get("/health")
        assert h.status_code == 200
        assert h.json()["mode"] == "standalone"

        r = await client.post(
            "/v1/stocks/AAPL/report",
            json={"as_of": "2025-12-01", "include_live_news": False},
        )
        assert r.status_code == 200
        assert r.json()["ticker"] == "AAPL"

        d = await client.post(
            "/v1/stocks/AAPL/discuss",
            json={"question": "Analizza i margini", "as_of": "2025-12-01"},
        )
        assert d.status_code == 200
        assert d.json()["ticker"] == "AAPL"


@pytest.mark.asyncio
async def test_mcp_standalone_fallback(monkeypatch):
    settings = Settings(env="dev", llm_mock_response="MCP standalone ok.")
    fake_engine = StockResearchEngine(
        engine=None,
        settings=settings,
        edgar_client=_fake_edgar(),
        market_adapter=_fake_market_adapter(),
    )
    monkeypatch.setenv("NEWSAGENT_MCP_STANDALONE", "1")
    monkeypatch.setattr(mcp_server, "_standalone_engine", lambda: fake_engine)

    res = await mcp_server.stock_report("AAPL", as_of="2025-12-01", include_live_news=False)
    assert res["ticker"] == "AAPL"
    assert res["fundamentals"]["ttm"]["metrics"]["revenue"]["value"] == 400_000_000_000

    disc = await mcp_server.stock_discuss("AAPL", "Quali sono i rischi?", use_llm=True)
    assert disc["ticker"] == "AAPL"
    assert disc["llm_available"] is True


def test_rss_parsing_and_headline_sentiment():
    xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel><title>News</title>
      <item>
        <title>NVIDIA beats earnings estimates with record AI revenue growth</title>
        <link>https://example.com/nvda-beats</link>
        <pubDate>Fri, 04 Dec 2026 15:00:00 GMT</pubDate>
        <source url="https://www.reuters.com">Reuters</source>
        <description>&lt;p&gt;Strong demand drives surge in profit.&lt;/p&gt;</description>
      </item>
      <item>
        <title>Chipmaker faces antitrust probe and tariff risk</title>
        <link>https://example.com/nvda-risk</link>
        <pubDate>Thu, 03 Dec 2026 10:00:00 GMT</pubDate>
      </item>
    </channel></rss>"""
    items = _parse_rss_items(xml, "NVDA", "news.google.com")
    assert len(items) == 2
    assert items[0]["source_domain"] == "reuters.com"
    assert items[0]["sentiment"] > 0.3
    assert items[1]["sentiment"] < -0.3
    assert _score_headline_sentiment("Neutral headline about Tuesday") == 0.0


@pytest.mark.asyncio
async def test_stock_search_endpoint(monkeypatch):
    from newsagent.api import stock_research as sr

    async def _fake_search(q: str, *, limit: int = 8):
        return [
            {"symbol": "GOOG", "name": "Alphabet Inc.", "exchange": "NASDAQ", "type": "EQUITY"},
            {"symbol": "ENI.MI", "name": "ENI", "exchange": "Milan", "type": "EQUITY"},
        ]

    monkeypatch.setattr(sr, "search_equities", _fake_search)
    monkeypatch.setattr("newsagent.api.standalone.search_equities", _fake_search)

    app = create_standalone_app(Settings(env="dev"))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        r = await client.get("/v1/stocks/search", params={"q": "Google"})
    assert r.status_code == 200
    data = r.json()
    assert data[0]["symbol"] == "GOOG"
    assert data[1]["symbol"] == "ENI.MI"


@pytest.mark.asyncio
async def test_analyze_news_item_endpoint():
    mock_json = '{"verdict": "POSITIVA", "summary": "Nvidia interrompe la serie negativa e sale leggermente.", "reason": "Il recupero interrompe 5 sedute di cali in attesa del 10-Q."}'
    settings = Settings(env="dev", llm_mock_response=mock_json)
    app = create_standalone_app(settings)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        r = await client.post(
            "/v1/stocks/news/analyze",
            json={
                "title": "Nvidia stock poised to snap 5-day losing streak as investors await financial 10-Q report",
                "summary": "Nvidia stock was poised to snap a 5-day losing streak on Wednesday as shares gained modestly.",
                "ticker": "NVDA",
                "lang": "it",
                "sentiment_label": "negative",
                "sentiment_score": -0.55,
            },
        )
    assert r.status_code == 200
    data = r.json()
    assert data["verdict"] == "POSITIVA"
    assert "interrompe" in data["summary"]
    assert "10-Q" in data["reason"]
    assert data["llm_used"] is True


@pytest.mark.asyncio
async def test_edgar_empty_ifrs_triggers_yahoo_fallback():
    from newsagent.fundamentals.yahoo_fundamentals import YahooFundamentalsClient

    empty_edgar = ResearchClient(offline=True)
    empty_edgar.companyfacts = lambda ticker: {"cik": 1046179, "entityName": "TSMC", "facts": {}}  # type: ignore[method-assign]

    def yh_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "timeseries": {
                    "result": [
                        {
                            "meta": {"type": ["annualTotalRevenue"]},
                            "annualTotalRevenue": [
                                {"asOfDate": "2024-12-31", "currencyCode": "TWD", "reportedValue": {"raw": 2_000_000_000_000.0}},
                                {"asOfDate": "2025-12-31", "currencyCode": "TWD", "reportedValue": {"raw": 2_500_000_000_000.0}},
                            ],
                        }
                    ]
                }
            },
        )

    yh_client = YahooFundamentalsClient(
        client=httpx.AsyncClient(transport=httpx.MockTransport(yh_handler))
    )
    engine = StockResearchEngine(
        engine=None,
        settings=Settings(env="dev"),
        edgar_client=empty_edgar,
        market_adapter=_fake_market_adapter(),
        yahoo_fundamentals=yh_client,
    )
    rep = await engine.generate_report(
        "TSM",
        StockReportRequest(as_of=date(2026, 12, 9), include_live_news=False, use_llm=False),
    )
    assert rep["fundamentals"]["source"] == "yahoo_finance_fundamentals"
    assert len(rep["fundamentals"]["annual"]) == 2
    assert rep["fundamentals"]["factors"]["factors"]["growth"]["revenue_yoy"] == pytest.approx(0.25)
