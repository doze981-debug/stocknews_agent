import httpx
import pytest
from newsagent.fundamentals.yahoo_fundamentals import (
    YahooFundamentalsClient,
    parse_yahoo_timeseries,
)


def _sample_timeseries() -> dict:
    return {
        "timeseries": {
            "result": [
                {
                    "meta": {"type": ["annualTotalRevenue"]},
                    "annualTotalRevenue": [
                        {"asOfDate": "2024-12-31", "currencyCode": "EUR", "reportedValue": {"raw": 80_000_000_000.0}},
                        {"asOfDate": "2025-12-31", "currencyCode": "EUR", "reportedValue": {"raw": 88_000_000_000.0}},
                    ],
                },
                {
                    "meta": {"type": ["annualNetIncome"]},
                    "annualNetIncome": [
                        {"asOfDate": "2024-12-31", "currencyCode": "EUR", "reportedValue": {"raw": 4_000_000_000.0}},
                        {"asOfDate": "2025-12-31", "currencyCode": "EUR", "reportedValue": {"raw": 5_000_000_000.0}},
                    ],
                },
                {
                    "meta": {"type": ["annualOperatingIncome"]},
                    "annualOperatingIncome": [
                        {"asOfDate": "2025-12-31", "currencyCode": "EUR", "reportedValue": {"raw": 10_000_000_000.0}},
                    ],
                },
                {
                    "meta": {"type": ["annualStockholdersEquity"]},
                    "annualStockholdersEquity": [
                        {"asOfDate": "2024-12-31", "currencyCode": "EUR", "reportedValue": {"raw": 45_000_000_000.0}},
                        {"asOfDate": "2025-12-31", "currencyCode": "EUR", "reportedValue": {"raw": 50_000_000_000.0}},
                    ],
                },
                {
                    "meta": {"type": ["annualOperatingCashFlow"]},
                    "annualOperatingCashFlow": [
                        {"asOfDate": "2025-12-31", "currencyCode": "EUR", "reportedValue": {"raw": 13_000_000_000.0}},
                    ],
                },
                {
                    "meta": {"type": ["annualCapitalExpenditure"]},
                    "annualCapitalExpenditure": [
                        {"asOfDate": "2025-12-31", "currencyCode": "EUR", "reportedValue": {"raw": -3_000_000_000.0}},
                    ],
                },
                {
                    "meta": {"type": ["annualDilutedEPS"]},
                    "annualDilutedEPS": [
                        {"asOfDate": "2024-12-31", "currencyCode": "EUR", "reportedValue": {"raw": 1.2}},
                        {"asOfDate": "2025-12-31", "currencyCode": "EUR", "reportedValue": {"raw": 1.5}},
                    ],
                },
            ]
        }
    }


def test_parse_yahoo_timeseries_eur_and_capex_sign():
    rows, ccy = parse_yahoo_timeseries(
        "ENI.MI", _sample_timeseries(), prefix="annual", as_of="2026-12-09", limit=5
    )
    assert ccy == "EUR"
    assert len(rows) == 2
    assert rows[0]["end"] == "2025-12-31"
    assert rows[0]["metrics"]["revenue"]["value"] == 88_000_000_000.0
    assert rows[0]["metrics"]["capex"]["value"] == 3_000_000_000.0
    assert rows[0]["derived"]["free_cash_flow"] == 10_000_000_000.0


@pytest.mark.asyncio
async def test_yahoo_fundamentals_client_bundle():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=_sample_timeseries())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = YahooFundamentalsClient(client=http)
        bundle = await client.fetch_bundle(
            "ENI.MI", as_of="2026-12-09", market_cap=50_000_000_000.0, price=15.0
        )
    assert bundle["error"] is None
    assert bundle["currency"] == "EUR"
    factors = bundle["factors"]["factors"]
    assert factors["growth"]["revenue_yoy"] == pytest.approx(88 / 80 - 1)
    assert factors["quality"]["roe"] == pytest.approx(5 / 47.5)
    assert factors["value"]["pe"] == pytest.approx(15.0 / 1.5)
