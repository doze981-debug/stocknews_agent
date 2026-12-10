from datetime import UTC, datetime, timedelta

import httpx
import pytest
from newsagent.fundamentals.calculator import (
    compute_horizon_sentiment,
    detect_contradictions,
    resolve_market_inputs,
)
from newsagent.fundamentals.market_data import MarketDataAdapter, MarketSnapshot, parse_yahoo_chart


def test_compute_horizon_sentiment_buckets():
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    articles = [
        {"published_at": now - timedelta(days=2), "sentiment": 0.6, "relevance": 0.9, "source_domain": "reuters.com", "entities": [{"value": "AAPL"}]},
        {"published_at": now - timedelta(days=30), "sentiment": -0.4, "relevance": 0.8, "source_domain": "bloomberg.com", "entities": [{"value": "AAPL"}]},
        {"published_at": now - timedelta(days=180), "sentiment": 0.1, "relevance": 0.5, "source_domain": "sec.gov", "entities": []},
        {"published_at": now - timedelta(days=500), "sentiment": 0.5, "relevance": 1.0, "source_domain": "wsj.com", "entities": []},
    ]
    res = compute_horizon_sentiment(articles, now=now)
    assert res["overall"]["article_count"] == 4
    assert res["horizons"]["short"]["article_count"] == 1
    assert res["horizons"]["short"]["avg_sentiment"] == 0.6
    assert res["horizons"]["medium"]["article_count"] == 1
    assert res["horizons"]["medium"]["avg_sentiment"] == -0.4
    assert res["horizons"]["long"]["article_count"] == 1
    assert res["horizons"]["historical"]["article_count"] == 1
    assert res["momentum"]["short_vs_medium"] == 1.0


def test_detect_contradictions():
    factors = {
        "factors": {
            "growth": {"revenue_yoy": -0.10, "net_income_yoy": -0.20},
            "quality": {"operating_margin": 0.15, "long_term_debt_to_equity": 2.5, "current_ratio": 0.9},
        }
    }
    sentiment = {
        "overall": {"avg_sentiment": 0.4},
        "horizons": {"short": {"avg_sentiment": 0.5}, "medium": {"avg_sentiment": -0.1}},
    }
    market = MarketSnapshot(ticker="AAPL", returns={"1m": -0.20})
    conflicts = detect_contradictions(factors=factors, sentiment_summary=sentiment, market=market)
    types = {c["type"] for c in conflicts}
    assert "horizon_sentiment_divergence" in types
    assert "bullish_news_vs_contracting_revenue" in types
    assert "bullish_narrative_vs_balance_sheet_stress" in types
    assert "price_drawdown_vs_positive_news" in types


def test_resolve_market_inputs_estimates_cap_from_edgar_shares():
    snap = MarketSnapshot(ticker="AAPL", price=200.0, market_cap=None, source="yahoo_finance")
    ttm = {"ttm": {"metrics": {"shares_diluted": {"value": 10_000_000}}}}
    price, cap, src = resolve_market_inputs(snap, ttm)
    assert price == 200.0
    assert cap == 2_000_000_000.0
    assert "edgar_diluted_shares_est" in src


def test_parse_yahoo_chart_returns():
    closes = [100.0 + i * 0.5 for i in range(300)]
    payload = {
        "chart": {
            "result": [
                {
                    "meta": {"regularMarketPrice": closes[-1], "chartPreviousClose": closes[-2], "currency": "USD"},
                    "indicators": {"quote": [{"close": closes}]},
                }
            ]
        }
    }
    parsed = parse_yahoo_chart("AAPL", payload)
    assert parsed["price"] == closes[-1]
    assert parsed["returns"]["1w"] is not None
    assert parsed["returns"]["1y"] is not None
    assert parsed["volatility_30d_ann"] is not None


@pytest.mark.asyncio
async def test_market_data_adapter_finnhub_plus_yahoo():
    def handler(request: httpx.Request) -> httpx.Response:
        if "finnhub.io/api/v1/quote" in str(request.url):
            return httpx.Response(200, json={"c": 210.0, "pc": 200.0})
        if "finnhub.io/api/v1/stock/profile2" in str(request.url):
            return httpx.Response(200, json={"marketCapitalization": 3000.0, "shareOutstanding": 15.0, "name": "Apple Inc", "finnhubIndustry": "Technology"})
        if "finance.yahoo.com" in str(request.url):
            return httpx.Response(200, json={"chart": {"result": [{"meta": {"regularMarketPrice": 210.0}, "indicators": {"quote": [{"close": [190.0, 200.0, 205.0, 210.0]}]}}]}})
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        adapter = MarketDataAdapter(finnhub_api_key="demo", client=client)
        snap = await adapter.fetch_snapshot("AAPL")
    assert snap.price == 210.0
    assert snap.market_cap == 3_000_000_000.0
    assert snap.company_name == "Apple Inc"
    assert snap.source == "finnhub+yahoo_finance"
