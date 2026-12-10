"""Lightweight market price, market-cap, and multi-horizon return adapter.

Fetches current quotes/profiles from Finnhub (when configured) and historical daily closes
from Yahoo Finance chart API for deterministic multi-horizon return & volatility calculations.
"""

from __future__ import annotations

import itertools
import math
from datetime import UTC, date, datetime
from typing import Any

import httpx
import structlog
from pydantic import BaseModel, Field

log = structlog.get_logger(__name__)

FINNHUB_BASE = "https://finnhub.io/api/v1"
YAHOO_CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"


class MarketSnapshot(BaseModel):
    ticker: str
    price: float | None = None
    previous_close: float | None = None
    change_pct_1d: float | None = None
    market_cap: float | None = None
    shares_outstanding: float | None = None
    currency: str = "USD"
    sector: str | None = None
    industry: str | None = None
    company_name: str | None = None
    returns: dict[str, float | None] = Field(default_factory=dict)
    volatility_30d_ann: float | None = None
    high_52w: float | None = None
    low_52w: float | None = None
    source: str = "unavailable"
    price_mode: str = "live_quote"
    as_of: str | None = None
    fetched_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    caveat: str = (
        "Live/latest market snapshot; historical point-in-time queries use historical_close."
    )


def _compute_return(closes: list[float], trading_days_back: int) -> float | None:
    if len(closes) <= trading_days_back:
        return None
    latest = closes[-1]
    past = closes[-1 - trading_days_back]
    if past <= 0:
        return None
    return (latest / past) - 1.0


def _compute_volatility_30d(closes: list[float]) -> float | None:
    if len(closes) < 22:
        return None
    window = closes[-31:]
    log_rets: list[float] = []
    for prev, cur in itertools.pairwise(window):
        if prev > 0 and cur > 0:
            log_rets.append(math.log(cur / prev))
    if len(log_rets) < 10:
        return None
    mean = sum(log_rets) / len(log_rets)
    var = sum((r - mean) ** 2 for r in log_rets) / (len(log_rets) - 1)
    return math.sqrt(var) * math.sqrt(252.0)


def parse_yahoo_chart(
    ticker: str,
    payload: dict[str, Any],
    *,
    as_of: date | None = None,
) -> dict[str, Any]:
    """Extract price, 52w range, returns (1w/1m/3m/6m/1y/5y) and 30d vol from Yahoo chart JSON."""
    result = (payload.get("chart") or {}).get("result") or []
    if not result:
        return {}
    entry = result[0]
    meta = entry.get("meta") or {}
    quote = ((entry.get("indicators") or {}).get("quote") or [{}])[0]
    raw_closes = quote.get("close") or []
    timestamps = entry.get("timestamp") or []
    today_utc = datetime.now(UTC).date()
    is_historical = as_of is not None and as_of < today_utc

    if is_historical:
        closes = [
            float(c)
            for ts, c in zip(timestamps, raw_closes)
            if isinstance(ts, (int, float))
            and datetime.fromtimestamp(ts, UTC).date() <= as_of
            and isinstance(c, (int, float))
            and c > 0
        ]
        price = closes[-1] if closes else None
        prev_close = closes[-2] if len(closes) >= 2 else None
        price_mode = "historical_close" if price is not None else "unavailable"
    else:
        closes = [float(c) for c in raw_closes if isinstance(c, (int, float)) and c > 0]
        price = meta.get("regularMarketPrice")
        if price is None and closes:
            price = closes[-1]
        prev_close = meta.get("regularMarketPreviousClose") or meta.get("previousClose")
        if prev_close is None and len(closes) >= 2:
            prev_close = closes[-2]
        if prev_close is None:
            prev_close = meta.get("chartPreviousClose")
        price_mode = "live_quote" if price is not None else "unavailable"

    change_1d = (
        ((float(price) / float(prev_close)) - 1.0)
        if price is not None and prev_close not in (None, 0)
        else None
    )
    trailing_1y = closes[-252:] if len(closes) >= 2 else closes
    return {
        "price": float(price) if price is not None else None,
        "previous_close": float(prev_close) if prev_close is not None else None,
        "change_pct_1d": change_1d,
        "currency": meta.get("currency") or "USD",
        "company_name": meta.get("longName") or meta.get("shortName"),
        "price_mode": price_mode,
        "returns": {
            "1w": _compute_return(closes, 5),
            "1m": _compute_return(closes, 21),
            "3m": _compute_return(closes, 63),
            "6m": _compute_return(closes, 126),
            "1y": _compute_return(closes, 252),
            "5y": _compute_return(closes, min(len(closes) - 1, 1260)) if len(closes) > 260 else None,
        },
        "volatility_30d_ann": _compute_volatility_30d(closes),
        "high_52w": max(trailing_1y) if trailing_1y else None,
        "low_52w": min(trailing_1y) if trailing_1y else None,
    }


class MarketDataAdapter:
    """Async market data adapter combining Finnhub (when key is set) and Yahoo Finance chart."""

    def __init__(
        self,
        *,
        finnhub_api_key: str = "",
        timeout_s: float = 10.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._finnhub_key = finnhub_api_key.strip()
        self._timeout_s = timeout_s
        self._client = client

    async def fetch_snapshot(
        self,
        ticker: str,
        *,
        as_of: date | str | None = None,
    ) -> MarketSnapshot:
        symbol = ticker.strip().upper()
        now = datetime.now(UTC)
        as_of_date = date.fromisoformat(as_of) if isinstance(as_of, str) else as_of
        is_historical = as_of_date is not None and as_of_date < now.date()

        own_client = self._client is None
        client = self._client or httpx.AsyncClient(
            timeout=self._timeout_s,
            headers={"User-Agent": "MDQuantLab-StockNewsAgent/1.0"},
        )
        try:
            yahoo_data = await self._fetch_yahoo(client, symbol, as_of=as_of_date)
            finnhub_data = (
                await self._fetch_finnhub(client, symbol)
                if self._finnhub_key and not is_historical
                else {}
            )

            price = finnhub_data.get("price") or yahoo_data.get("price")
            prev_close = finnhub_data.get("previous_close") or yahoo_data.get("previous_close")
            change_1d = finnhub_data.get("change_pct_1d")
            if change_1d is None:
                change_1d = yahoo_data.get("change_pct_1d")

            sources = []
            if finnhub_data:
                sources.append("finnhub")
            if yahoo_data:
                sources.append("yahoo_finance")

            price_mode = (
                yahoo_data.get("price_mode")
                or ("live_quote" if price is not None else "unavailable")
            )
            if is_historical and finnhub_data.get("price"):
                price_mode = "live_quote"

            return MarketSnapshot(
                ticker=symbol,
                price=price,
                previous_close=prev_close,
                change_pct_1d=change_1d,
                market_cap=None if is_historical else finnhub_data.get("market_cap"),
                shares_outstanding=None if is_historical else finnhub_data.get("shares_outstanding"),
                currency=finnhub_data.get("currency") or yahoo_data.get("currency") or "USD",
                sector=finnhub_data.get("sector"),
                industry=finnhub_data.get("industry"),
                company_name=finnhub_data.get("company_name") or yahoo_data.get("company_name"),
                returns=yahoo_data.get("returns") or {},
                volatility_30d_ann=yahoo_data.get("volatility_30d_ann"),
                high_52w=yahoo_data.get("high_52w"),
                low_52w=yahoo_data.get("low_52w"),
                source="+".join(sources) if sources else "unavailable",
                price_mode=price_mode,
                as_of=as_of_date.isoformat() if as_of_date else None,
                fetched_at=now,
                caveat=(
                    f"Historical point-in-time close as of {as_of_date.isoformat()}."
                    if is_historical
                    else "Live/latest market snapshot; never use live prices as historical point-in-time backtest inputs."
                ),
            )
        finally:
            if own_client:
                await client.aclose()

    async def _fetch_finnhub(self, client: httpx.AsyncClient, symbol: str) -> dict[str, Any]:
        out: dict[str, Any] = {}
        try:
            q_resp = await client.get(
                f"{FINNHUB_BASE}/quote",
                params={"symbol": symbol, "token": self._finnhub_key},
            )
            if q_resp.status_code == 200:
                q = q_resp.json()
                c = q.get("c")
                pc = q.get("pc")
                if isinstance(c, (int, float)) and c > 0:
                    out["price"] = float(c)
                if isinstance(pc, (int, float)) and pc > 0:
                    out["previous_close"] = float(pc)
                if out.get("price") and out.get("previous_close"):
                    out["change_pct_1d"] = (out["price"] / out["previous_close"]) - 1.0
        except (httpx.HTTPError, ValueError) as exc:
            log.warning("finnhub_quote_failed", ticker=symbol, error=str(exc))

        try:
            p_resp = await client.get(
                f"{FINNHUB_BASE}/stock/profile2",
                params={"symbol": symbol, "token": self._finnhub_key},
            )
            if p_resp.status_code == 200:
                p = p_resp.json()
                if isinstance(p, dict) and p:
                    mc = p.get("marketCapitalization")
                    sh = p.get("shareOutstanding")
                    if isinstance(mc, (int, float)) and mc > 0:
                        out["market_cap"] = float(mc) * 1_000_000.0
                    if isinstance(sh, (int, float)) and sh > 0:
                        out["shares_outstanding"] = float(sh) * 1_000_000.0
                    out["currency"] = p.get("currency")
                    out["sector"] = p.get("finnhubIndustry")
                    out["industry"] = p.get("finnhubIndustry")
                    out["company_name"] = p.get("name")
        except (httpx.HTTPError, ValueError) as exc:
            log.warning("finnhub_profile_failed", ticker=symbol, error=str(exc))
        return out

    async def _fetch_yahoo(
        self,
        client: httpx.AsyncClient,
        symbol: str,
        *,
        as_of: date | None = None,
    ) -> dict[str, Any]:
        chart_range = "5y"
        if as_of is not None and (datetime.now(UTC).date() - as_of).days > 1400:
            chart_range = "max"
        try:
            resp = await client.get(
                YAHOO_CHART_URL.format(symbol=symbol),
                params={"range": chart_range, "interval": "1d"},
            )
            if resp.status_code != 200:
                return {}
            return parse_yahoo_chart(symbol, resp.json(), as_of=as_of)
        except (httpx.HTTPError, ValueError) as exc:
            log.warning("yahoo_chart_failed", ticker=symbol, error=str(exc))
            return {}
