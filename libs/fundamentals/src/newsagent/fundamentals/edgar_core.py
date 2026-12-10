"""SEC EDGAR fundamentals: as-filed snapshots, no future information leakage."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import time
from datetime import date
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

TAGS = {
    "revenue": [
        ("us-gaap", t, "USD")
        for t in (
            "RevenueFromContractWithCustomerExcludingAssessedTax",
            "Revenues",
            "SalesRevenueNet",
            "RevenueFromContractWithCustomerIncludingAssessedTax",
        )
    ],
    "net_income": [("us-gaap", "NetIncomeLoss", "USD")],
    "operating_income": [("us-gaap", "OperatingIncomeLoss", "USD")],
    "gross_profit": [("us-gaap", "GrossProfit", "USD")],
    "assets": [("us-gaap", "Assets", "USD")],
    "liabilities": [("us-gaap", "Liabilities", "USD")],
    "equity": [
        ("us-gaap", t, "USD")
        for t in (
            "StockholdersEquity",
            "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
        )
    ],
    "current_assets": [("us-gaap", "AssetsCurrent", "USD")],
    "current_liabilities": [("us-gaap", "LiabilitiesCurrent", "USD")],
    "cash": [
        ("us-gaap", t, "USD")
        for t in (
            "CashAndCashEquivalentsAtCarryingValue",
            "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents",
        )
    ],
    "operating_cash_flow": [("us-gaap", "NetCashProvidedByUsedInOperatingActivities", "USD")],
    "capex": [("us-gaap", "PaymentsToAcquirePropertyPlantAndEquipment", "USD")],
    "eps_diluted": [("us-gaap", "EarningsPerShareDiluted", "USD/shares")],
    "shares_diluted": [("us-gaap", "WeightedAverageNumberOfDilutedSharesOutstanding", "shares")],
    "long_term_debt": [
        ("us-gaap", t, "USD") for t in ("LongTermDebtNoncurrent", "LongTermDebt")
    ],
    "depreciation_amortization": [
        ("us-gaap", t, "USD")
        for t in (
            "DepreciationDepletionAndAmortization",
            "DepreciationAndAmortization",
            "Depreciation",
        )
    ],
    "interest_expense": [
        ("us-gaap", t, "USD")
        for t in ("InterestExpense", "InterestExpenseDebt")
    ],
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
FORMS = {"10-K", "10-K/A", "10-Q", "10-Q/A", "20-F", "20-F/A", "40-F", "40-F/A"}


class EdgarError(Exception):
    pass


class EdgarClient:
    def __init__(
        self,
        user_agent: str | None = None,
        cache_dir: str | Path = ".edgar_cache",
        ttl_seconds: int = 86400,
        min_interval: float = 0.25,
        offline: bool = False,
    ) -> None:
        self.user_agent = user_agent or os.getenv("SEC_USER_AGENT", "")
        self.cache_dir = Path(cache_dir)
        self.ttl_seconds = ttl_seconds
        self.min_interval = min_interval
        self.offline = offline
        self._last_request = 0.0

    def _fetch(self, url: str) -> dict:
        try:
            self.cache_dir.mkdir(parents=True, exist_ok=True)
        except OSError:
            self.cache_dir = Path(tempfile.gettempdir()) / "edgar_cache"
            self.cache_dir.mkdir(parents=True, exist_ok=True)
        path = self.cache_dir / (hashlib.sha256(url.encode()).hexdigest() + ".json")
        if path.exists() and (
            self.offline or time.time() - path.stat().st_mtime < self.ttl_seconds
        ):
            return json.loads(path.read_text(encoding="utf-8"))
        if self.offline:
            raise EdgarError(f"Offline cache miss: {url}")
        if not self.user_agent or "@" not in self.user_agent:
            raise EdgarError(
                "Set SEC_USER_AGENT='Your Organization contact@example.com' before accessing SEC"
            )
        remaining = self.min_interval - (time.monotonic() - self._last_request)
        if remaining > 0:
            time.sleep(remaining)
        request = Request(
            url,
            headers={
                "User-Agent": self.user_agent,
                "Accept": "application/json",
                "Accept-Encoding": "identity",
            },
        )
        for attempt in range(4):
            try:
                self._last_request = time.monotonic()
                with urlopen(request, timeout=30) as r:
                    payload = json.loads(r.read().decode("utf-8"))
                tmp = path.with_suffix(".tmp")
                tmp.write_text(json.dumps(payload), encoding="utf-8")
                tmp.replace(path)
                return payload
            except HTTPError as e:
                if e.code not in (429, 500, 502, 503, 504) or attempt == 3:
                    raise EdgarError(f"SEC HTTP {e.code}: {url}") from e
                time.sleep(2**attempt + 1)
            except (URLError, TimeoutError) as e:
                if attempt == 3:
                    raise EdgarError(f"SEC request failed: {e}") from e
                time.sleep(2**attempt + 1)
        raise EdgarError("Unreachable")

    def cik(self, ticker: str) -> str:
        symbol = ticker.strip().upper().replace(".", "-")
        if not re.fullmatch(r"[A-Z0-9-]{1,15}", symbol):
            raise EdgarError("Invalid ticker")
        mapping = self._fetch("https://www.sec.gov/files/company_tickers.json")
        for record in mapping.values():
            if str(record["ticker"]).upper().replace(".", "-") == symbol:
                return str(record["cik_str"]).zfill(10)
        raise EdgarError(f"Ticker not found in SEC mapping: {ticker}")

    def companyfacts(self, ticker: str) -> dict:
        cik = self.cik(ticker)
        return self._fetch(f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json")

    @staticmethod
    def _choose(
        facts: dict, variants: list[tuple[str, str, str]], as_of: str, period: str, field: str
    ) -> dict | None:
        candidates = []
        for priority, (taxonomy, tag, unit) in enumerate(variants):
            concept = facts.get(taxonomy, {}).get(tag, {})
            for point in concept.get("units", {}).get(unit, []):
                if point.get("form") not in FORMS or point.get("filed", "9999") > as_of:
                    continue
                if "val" not in point or "end" not in point:
                    continue
                if field in INSTANT:
                    if point.get("start"):
                        continue
                else:
                    if not point.get("start"):
                        continue
                    days = (date.fromisoformat(point["end"]) - date.fromisoformat(point["start"])).days
                    if period == "annual" and not 330 <= days <= 380:
                        continue
                    if period == "quarterly" and not 70 <= days <= 110:
                        continue
                candidates.append((point, priority, taxonomy, tag, unit))
        if not candidates:
            return None
        latest_end = max(x[0]["end"] for x in candidates)
        cohort = [x for x in candidates if x[0]["end"] == latest_end]
        point, _, taxonomy, tag, unit = min(
            cohort,
            key=lambda x: (
                x[1],
                -date.fromisoformat(x[0]["filed"]).toordinal(),
                x[0].get("accn", ""),
            ),
        )
        return {
            "value": point["val"],
            "unit": unit,
            "start": point.get("start"),
            "end": point["end"],
            "filed": point["filed"],
            "form": point.get("form"),
            "accession": point.get("accn"),
            "taxonomy": taxonomy,
            "tag": tag,
        }

    def snapshot(self, ticker: str, as_of: str | None = None, period: str = "annual") -> dict:
        if period not in ("annual", "quarterly"):
            raise EdgarError("period must be 'annual' or 'quarterly'")
        as_of = as_of or date.today().isoformat()
        try:
            cutoff = date.fromisoformat(as_of)
        except ValueError as e:
            raise EdgarError("as_of must be YYYY-MM-DD") from e
        if cutoff > date.today():
            raise EdgarError("as_of cannot be in the future")
        payload = self.companyfacts(ticker)
        facts = payload.get("facts", {})
        metrics = {
            name: self._choose(facts, tags, as_of, period, name) for name, tags in TAGS.items()
        }

        def val(key: str):
            return metrics[key]["value"] if metrics[key] else None

        def ratio(n: str, d: str):
            a, b = val(n), val(d)
            return (a / b) if a is not None and b not in (None, 0) else None

        derived = {
            "gross_margin": ratio("gross_profit", "revenue"),
            "operating_margin": ratio("operating_income", "revenue"),
            "net_margin": ratio("net_income", "revenue"),
            "current_ratio": ratio("current_assets", "current_liabilities"),
            "debt_to_equity_long_term_only": ratio("long_term_debt", "equity"),
        }
        ocf, capex = val("operating_cash_flow"), val("capex")
        derived["free_cash_flow"] = (ocf - capex) if ocf is not None and capex is not None else None

        def aligned(*keys: str) -> bool:
            pts = [metrics[k] for k in keys]
            return (
                all(pts)
                and len({p["end"] for p in pts}) == 1
                and (period != "quarterly" or len({p.get("start") for p in pts if p.get("start")}) <= 1)
            )

        pairs = {
            "gross_margin": ("gross_profit", "revenue"),
            "operating_margin": ("operating_income", "revenue"),
            "net_margin": ("net_income", "revenue"),
            "current_ratio": ("current_assets", "current_liabilities"),
            "debt_to_equity_long_term_only": ("long_term_debt", "equity"),
            "free_cash_flow": ("operating_cash_flow", "capex"),
        }
        for metric, keys in pairs.items():
            if not aligned(*keys):
                derived[metric] = None
        return {
            "ticker": ticker.upper(),
            "cik": str(payload.get("cik", "")).zfill(10),
            "company": payload.get("entityName"),
            "as_of": as_of,
            "period": period,
            "currency_note": "USD-based concepts only; missing data is null",
            "metrics": metrics,
            "derived": derived,
            "source": f"https://data.sec.gov/api/xbrl/companyfacts/CIK{str(payload.get('cik', '')).zfill(10)}.json",
        }
