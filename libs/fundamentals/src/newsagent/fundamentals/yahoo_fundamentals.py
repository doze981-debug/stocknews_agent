"""Yahoo Finance fundamentals adapter for European & non-US stocks.

Normalizes Yahoo `fundamentals-timeseries` annual and quarterly series into the same
statement/TTM/factor schema used by SEC EDGAR ResearchClient, with explicit provenance.
"""

from __future__ import annotations

import itertools
import time
from datetime import date
from typing import Any

import httpx
import structlog

from .edgar_research import _calc, _ratio, _safe_growth, _v
from .validator import validate_statement

log = structlog.get_logger(__name__)

TIMESERIES_URL = "https://query1.finance.yahoo.com/ws/fundamentals-timeseries/v1/finance/timeseries/{symbol}"

# Map our canonical metric names -> Yahoo Finance timeseries base names
METRIC_MAP: dict[str, tuple[str, ...]] = {
    "revenue": ("TotalRevenue", "OperatingRevenue"),
    "net_income": ("NetIncome", "NetIncomeCommonStockholders"),
    "operating_income": ("OperatingIncome", "EBIT"),
    "gross_profit": ("GrossProfit",),
    "assets": ("TotalAssets",),
    "liabilities": ("TotalLiabilitiesNetMinorityInterest",),
    "equity": ("StockholdersEquity", "CommonStockEquity"),
    "current_assets": ("CurrentAssets",),
    "current_liabilities": ("CurrentLiabilities",),
    "cash": ("CashAndCashEquivalents", "CashCashEquivalentsAndShortTermInvestments"),
    "operating_cash_flow": ("OperatingCashFlow",),
    "capex": ("CapitalExpenditure",),
    "eps_diluted": ("DilutedEPS", "BasicEPS"),
    "shares_diluted": ("DilutedAverageShares", "BasicAverageShares", "OrdinarySharesNumber"),
    "long_term_debt": ("LongTermDebt", "LongTermDebtAndCapitalLeaseObligation"),
    "depreciation_amortization": ("ReconciledDepreciation", "DepreciationAndAmortization"),
    "interest_expense": ("InterestExpense", "InterestExpenseNonOperating"),
}

INSTANT = {
    "assets",
    "liabilities",
    "equity",
    "current_assets",
    "current_liabilities",
    "cash",
    "long_term_debt",
}
FLOW = set(METRIC_MAP) - INSTANT


def _ratio(a: float | None, b: float | None) -> float | None:
    return (a / b) if a is not None and b is not None and b != 0 else None


def _safe_growth(new: float | None, old: float | None) -> float | None:
    return (new / old - 1.0) if new is not None and old is not None and old > 0 else None


def _v(row: dict[str, Any] | None, name: str) -> float | None:
    if not row:
        return None
    p = (row.get("metrics") or {}).get(name)
    return p["value"] if isinstance(p, dict) else None


def _calc(row: dict[str, Any]) -> dict[str, float | None]:
    ocf = _v(row, "operating_cash_flow")
    capex = _v(row, "capex")
    fcf = (ocf - abs(capex)) if ocf is not None and capex is not None else None
    return {
        "gross_margin": _ratio(_v(row, "gross_profit"), _v(row, "revenue")),
        "operating_margin": _ratio(_v(row, "operating_income"), _v(row, "revenue")),
        "net_margin": _ratio(_v(row, "net_income"), _v(row, "revenue")),
        "current_ratio": _ratio(_v(row, "current_assets"), _v(row, "current_liabilities")),
        "long_term_debt_to_equity": _ratio(_v(row, "long_term_debt"), _v(row, "equity")),
        "free_cash_flow": fcf,
    }


def parse_yahoo_timeseries(
    symbol: str,
    payload: dict[str, Any],
    *,
    prefix: str,
    as_of: str,
    limit: int,
) -> tuple[list[dict[str, Any]], str]:
    """Parse Yahoo fundamentals-timeseries JSON into standardized statement rows."""
    results = (payload.get("timeseries") or {}).get("result") or []
    by_metric_end: dict[str, dict[str, dict[str, Any]]] = {k: {} for k in METRIC_MAP}
    detected_currency = "USD"

    for series in results:
        meta = series.get("meta") or {}
        types = meta.get("type") or []
        if not types:
            continue
        series_type = types[0]
        if not series_type.startswith(prefix):
            continue
        base_name = series_type.removeprefix(prefix)

        canonical: str | None = None
        for k, aliases in METRIC_MAP.items():
            if base_name in aliases:
                canonical = k
                break
        if canonical is None:
            continue

        for pt in series.get(series_type) or []:
            if not isinstance(pt, dict):
                continue
            end = pt.get("asOfDate")
            raw = (pt.get("reportedValue") or {}).get("raw")
            if not end or end > as_of or not isinstance(raw, (int, float)):
                continue
            ccy = pt.get("currencyCode") or detected_currency
            if ccy:
                detected_currency = ccy
            val = abs(float(raw)) if canonical == "capex" else float(raw)
            if end not in by_metric_end[canonical]:
                by_metric_end[canonical][end] = {
                    "value": val,
                    "unit": ccy,
                    "start": None,
                    "end": end,
                    "filed": end,
                    "form": "YH-FIN",
                    "accession": None,
                    "taxonomy": "yahoo-finance",
                    "tag": base_name,
                    "fy": int(end[:4]) if end[:4].isdigit() else None,
                    "fp": "FY" if prefix == "annual" else "Q",
                    "derivation": "yahoo_timeseries",
                    "components": [],
                }

    all_ends = sorted(
        {end for m_dict in by_metric_end.values() for end in m_dict},
        reverse=True,
    )
    rows: list[dict[str, Any]] = []
    period_label = "annual" if prefix == "annual" else "quarterly"
    for end in all_ends:
        metrics = {k: by_metric_end[k].get(end) for k in METRIC_MAP}
        if not any(metrics[k] for k in FLOW):
            continue
        row = {"end": end, "period": period_label, "metrics": metrics}
        row["derived"] = _calc(row)
        row["validation"] = validate_statement(row)
        row["coverage"] = {
            "present": sum(1 for v in metrics.values() if v is not None),
            "total": len(METRIC_MAP),
        }
        rows.append(row)
        if len(rows) >= limit:
            break
    return rows, detected_currency


class YahooFundamentalsClient:
    """Async Yahoo Finance fundamentals client for European and non-US equities."""

    def __init__(self, *, timeout_s: float = 12.0, client: httpx.AsyncClient | None = None) -> None:
        self._timeout_s = timeout_s
        self._client = client

    async def fetch_bundle(
        self,
        ticker: str,
        *,
        as_of: str | None = None,
        annual_limit: int = 5,
        quarterly_limit: int = 12,
        market_cap: float | None = None,
        price: float | None = None,
        market_currency: str | None = None,
    ) -> dict[str, Any]:
        symbol = ticker.strip().upper()
        as_of_str = as_of or date.today().isoformat()
        now_ts = int(time.time())
        start_ts = now_ts - 6 * 365 * 86400

        all_types: list[str] = []
        for aliases in METRIC_MAP.values():
            for alias in aliases:
                all_types.append(f"annual{alias}")
                all_types.append(f"quarterly{alias}")

        own_client = self._client is None
        client = self._client or httpx.AsyncClient(
            timeout=self._timeout_s,
            headers={"User-Agent": "Mozilla/5.0 (compatible; StockNewsAgent/1.0)"},
        )
        try:
            resp = await client.get(
                TIMESERIES_URL.format(symbol=symbol),
                params={
                    "type": ",".join(all_types),
                    "period1": str(start_ts),
                    "period2": str(now_ts),
                },
            )
            if resp.status_code != 200:
                return {"error": f"Yahoo fundamentals HTTP {resp.status_code} for {symbol}"}
            payload = resp.json()
        except (httpx.HTTPError, ValueError) as exc:
            log.warning("yahoo_fundamentals_failed", ticker=symbol, error=str(exc))
            return {"error": f"Yahoo fundamentals unavailable for {symbol}: {exc}"}
        finally:
            if own_client:
                await client.aclose()

        annual_rows, ccy_a = parse_yahoo_timeseries(
            symbol, payload, prefix="annual", as_of=as_of_str, limit=annual_limit
        )
        quarterly_rows, ccy_q = parse_yahoo_timeseries(
            symbol, payload, prefix="quarterly", as_of=as_of_str, limit=quarterly_limit
        )
        if not annual_rows and not quarterly_rows:
            return {"error": f"No fundamental series available for {symbol}"}

        currency = ccy_a or ccy_q or "USD"

        # Build TTM from 4 contiguous quarters if available
        ttm_block: dict[str, Any] | None = None
        if quarterly_rows:
            selected = quarterly_rows[:4]
            good = len(selected) == 4
            if good:
                for recent, older in itertools.pairwise(selected):
                    gap = (date.fromisoformat(recent["end"]) - date.fromisoformat(older["end"])).days
                    if not 70 <= gap <= 115:
                        good = False
            flow_metrics: dict[str, Any] = {}
            for key in FLOW:
                comps = [r["metrics"].get(key) for r in selected] if good else []
                if len(comps) == 4 and all(c is not None for c in comps):
                    flow_metrics[key] = {
                        "value": sum(c["value"] for c in comps),
                        "unit": comps[0]["unit"],
                        "end": selected[0]["end"],
                        "filed": selected[0]["end"],
                        "derivation": "sum_four_quarters_yahoo",
                    }
                else:
                    flow_metrics[key] = None
            instant = {k: quarterly_rows[0]["metrics"].get(k) for k in INSTANT}
            virtual = {"metrics": {**instant, **flow_metrics}}
            ttm_block = {
                "end": quarterly_rows[0]["end"],
                "metrics": virtual["metrics"],
                "derived": _calc(virtual),
                "complete_quarter_sequence": good,
            }

        # Build Quality / Growth / Value factors
        latest = annual_rows[0] if annual_rows else None
        prior = annual_rows[1] if len(annual_rows) > 1 else None
        derived = (latest or {}).get("derived") or {}
        avg_eq = (
            (_v(latest, "equity") + _v(prior, "equity")) / 2
            if prior and _v(latest, "equity") is not None and _v(prior, "equity") is not None
            else None
        )
        avg_assets = (
            (_v(latest, "assets") + _v(prior, "assets")) / 2
            if prior and _v(latest, "assets") is not None and _v(prior, "assets") is not None
            else None
        )

        # Normalize price currency vs fundamental currency (GBp -> GBP or live FX rate)
        eff_price = price
        eff_cap = market_cap
        cap_source = "market_adapter"
        same_ccy = True
        if market_currency and market_currency != currency:
            if market_currency == "GBp" and currency == "GBP":
                if eff_price is not None:
                    eff_price = eff_price / 100.0
                if eff_cap is not None:
                    eff_cap = eff_cap / 100.0
            else:
                fx = await self._fetch_fx_rate(market_currency, currency)
                if fx is not None:
                    if eff_price is not None:
                        eff_price = eff_price * fx
                    if eff_cap is not None:
                        eff_cap = eff_cap * fx
                    cap_source = f"{cap_source}+fx_{market_currency}_{currency}"
                else:
                    same_ccy = False

        # Estimate market_cap from latest quarterly/annual shares * price if missing
        latest_q = quarterly_rows[0] if quarterly_rows else None
        shares = (
            _v(latest_q, "shares_diluted")
            or _v(latest, "shares_diluted")
            or (((ttm_block or {}).get("metrics") or {}).get("shares_diluted") or {}).get("value")
        )
        if eff_cap is None and eff_price is not None and same_ccy and isinstance(shares, (int, float)) and shares > 0:
            eff_cap = eff_price * float(shares)
            cap_source = "yahoo_shares_x_price"

        # Prefer TTM flow metrics when complete, else latest annual
        ttm_ok = bool(ttm_block and ttm_block.get("complete_quarter_sequence"))
        ttm_m = (ttm_block or {}).get("metrics") or {}
        ttm_d = (ttm_block or {}).get("derived") or {}
        ni_for_val = (
            (ttm_m.get("net_income") or {}).get("value")
            if ttm_ok and (ttm_m.get("net_income") or {}).get("value") is not None
            else _v(latest, "net_income")
        )
        fcf_for_val = (
            ttm_d.get("free_cash_flow")
            if ttm_ok and ttm_d.get("free_cash_flow") is not None
            else derived.get("free_cash_flow")
        )
        eq_for_val = _v(latest_q, "equity") if _v(latest_q, "equity") is not None else _v(latest, "equity")
        eps_val = _v(latest, "eps_diluted")
        if eps_val is None and ni_for_val is not None and isinstance(shares, (int, float)) and shares > 0:
            eps_val = ni_for_val / float(shares)

        pe_val = _ratio(eff_price, eps_val) if same_ccy else None
        if pe_val is None and eff_cap is not None and same_ccy:
            pe_val = _ratio(eff_cap, ni_for_val)

        older_3y = annual_rows[3] if len(annual_rows) > 3 else None
        eq_latest = _v(latest, "equity")
        ebitda_val = derived.get("ebitda")
        net_debt_val = derived.get("net_debt")
        inv_cap = (
            (eq_latest + net_debt_val)
            if eq_latest is not None and net_debt_val is not None
            else None
        )
        roic_val = (
            _ratio(_v(latest, "operating_income"), inv_cap)
            if inv_cap is not None and inv_cap > 0
            else None
        )
        ev_ebitda = (
            _ratio(eff_cap + net_debt_val, ebitda_val)
            if same_ccy and eff_cap is not None and net_debt_val is not None and ebitda_val is not None and ebitda_val > 0
            else None
        )
        rev_latest = _v(latest, "revenue")
        rev_3y = _v(older_3y, "revenue") if older_3y else None
        rev_cagr_3y = (
            ((rev_latest / rev_3y) ** (1.0 / 3.0) - 1.0)
            if rev_latest is not None and rev_3y is not None and rev_latest > 0 and rev_3y > 0
            else None
        )

        factors_block = {
            "ticker": symbol,
            "as_of": as_of_str,
            "company": symbol,
            "latest_period_end": latest["end"] if latest else None,
            "prior_period_end": prior["end"] if prior else None,
            "currency": currency,
            "factors": {
                "quality": {
                    "roe": _ratio(_v(latest, "net_income"), avg_eq) if (avg_eq is not None and avg_eq > 0) else None,
                    "roa": _ratio(_v(latest, "net_income"), avg_assets) if (avg_assets is not None and avg_assets > 0) else None,
                    "roic": roic_val,
                    "operating_margin": derived.get("operating_margin"),
                    "net_margin": derived.get("net_margin"),
                    "free_cash_flow_margin": _ratio(derived.get("free_cash_flow"), _v(latest, "revenue")),
                    "current_ratio": derived.get("current_ratio"),
                    "long_term_debt_to_equity": derived.get("long_term_debt_to_equity"),
                    "interest_coverage": derived.get("interest_coverage"),
                    "net_debt": net_debt_val,
                    "ebitda": ebitda_val,
                },
                "growth": {
                    "revenue_yoy": _safe_growth(_v(latest, "revenue"), _v(prior, "revenue")),
                    "revenue_cagr_3y": rev_cagr_3y,
                    "net_income_yoy": _safe_growth(_v(latest, "net_income"), _v(prior, "net_income")),
                    "eps_diluted_yoy": _safe_growth(_v(latest, "eps_diluted"), _v(prior, "eps_diluted")),
                },
                "value": {
                    "earnings_yield": _ratio(ni_for_val, eff_cap) if same_ccy else None,
                    "free_cash_flow_yield": _ratio(fcf_for_val, eff_cap) if same_ccy else None,
                    "book_to_market": _ratio(eq_for_val, eff_cap) if (same_ccy and eq_for_val is not None and eq_for_val > 0) else None,
                    "pe": pe_val,
                    "pb": _ratio(eff_cap, eq_for_val) if (same_ccy and eq_for_val is not None and eq_for_val > 0) else None,
                    "ev_ebitda": ev_ebitda,
                },
            },
            "inputs": {
                "market_cap": eff_cap,
                "shares_outstanding": float(shares) if isinstance(shares, (int, float)) and shares > 0 else None,
                "price": eff_price,
                "source": cap_source,
            },
            "source": TIMESERIES_URL.format(symbol=symbol),
            "note": f"Yahoo Finance fundamentals ({currency}); not SEC as-filed point-in-time.",
        }

        return {
            "error": None,
            "source": "yahoo_finance_fundamentals",
            "currency": currency,
            "annual": annual_rows,
            "quarterly": quarterly_rows,
            "ttm": ttm_block,
            "factors": factors_block,
        }

    async def _fetch_fx_rate(self, from_ccy: str, to_ccy: str) -> float | None:
        pair = f"{from_ccy.upper()}{to_ccy.upper()}=X"
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{pair}"
        own_client = self._client is None
        client = self._client or httpx.AsyncClient(
            timeout=5.0,
            headers={"User-Agent": "Mozilla/5.0 (compatible; StockNewsAgent/1.0)"},
        )
        try:
            resp = await client.get(url, params={"range": "5d", "interval": "1d"})
            if resp.status_code != 200:
                return None
            res = (resp.json().get("chart") or {}).get("result") or []
            if not res:
                return None
            rate = (res[0].get("meta") or {}).get("regularMarketPrice")
            return float(rate) if isinstance(rate, (int, float)) and rate > 0 else None
        except (httpx.HTTPError, ValueError):
            return None
        finally:
            if own_client:
                await client.aclose()
