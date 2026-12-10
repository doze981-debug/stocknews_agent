"""Point-in-time standardized SEC financial statements and research factors.

No market data are fetched here. Fiscal quarters are derived only when supporting SEC
YTD observations are visible by the requested as_of date.
"""

from __future__ import annotations

import itertools
from datetime import date
from typing import Any

from .edgar_core import FORMS, INSTANT, TAGS, EdgarClient, EdgarError
from .validator import validate_statement

FLOW = set(TAGS) - INSTANT


def _duration(p: dict) -> int | None:
    if not p.get("start"):
        return None
    try:
        return (date.fromisoformat(p["end"]) - date.fromisoformat(p["start"])).days + 1
    except (ValueError, KeyError):
        return None


def _facts(payload: dict, metric: str, as_of: str) -> list[dict]:
    out = []
    for priority, (tax, tag, unit) in enumerate(TAGS[metric]):
        for p in payload.get("facts", {}).get(tax, {}).get(tag, {}).get("units", {}).get(unit, []):
            if (
                p.get("form") not in FORMS
                or p.get("filed", "9999") > as_of
                or not p.get("end")
                or not isinstance(p.get("val"), (int, float))
            ):
                continue
            try:
                if date.fromisoformat(p["end"]) > date.fromisoformat(as_of):
                    continue
            except ValueError:
                continue
            if metric in INSTANT and p.get("start"):
                continue
            if metric in FLOW and not p.get("start"):
                continue
            out.append(
                {
                    **{k: p.get(k) for k in ("val", "start", "end", "filed", "form", "accn", "fp", "fy", "frame")},
                    "priority": priority,
                    "taxonomy": tax,
                    "tag": tag,
                    "unit": unit,
                    "duration_days": _duration(p),
                }
            )
    return out


def _best(rows: list[dict]) -> dict | None:
    if not rows:
        return None
    return min(
        rows,
        key=lambda r: (r["priority"], -date.fromisoformat(r["filed"]).toordinal(), r.get("accn") or ""),
    )


def _public(
    p: dict | None,
    value: float | None = None,
    derivation: str = "reported",
    components: list | None = None,
) -> dict | None:
    if p is None:
        return None
    return {
        "value": p["val"] if value is None else value,
        "unit": p["unit"],
        "start": p["start"],
        "end": p["end"],
        "filed": p["filed"],
        "form": p["form"],
        "accession": p["accn"],
        "taxonomy": p["taxonomy"],
        "tag": p["tag"],
        "fy": p["fy"],
        "fp": p["fp"],
        "derivation": derivation,
        "components": components or [],
    }


def _yearly(rows: list[dict], end: str) -> dict | None:
    return _best(
        [
            r
            for r in rows
            if r["end"] == end and r["duration_days"] is not None and 330 <= r["duration_days"] <= 380
        ]
    )


def _quarter(rows: list[dict], end: str) -> dict | None:
    """Direct 3mo value, else same-fiscal-year YTD difference; supports Q4 FY - Q3 YTD."""
    direct = _best(
        [
            r
            for r in rows
            if r["end"] == end and r["duration_days"] is not None and 70 <= r["duration_days"] <= 110
        ]
    )
    if direct:
        return _public(direct)
    ends = [
        r
        for r in rows
        if r["end"] == end and r["duration_days"] is not None and 140 <= r["duration_days"] <= 380
    ]
    for cur in sorted(ends, key=lambda r: (r["priority"], -date.fromisoformat(r["filed"]).toordinal())):
        same = [
            p
            for p in rows
            if p["start"] == cur["start"]
            and p["end"] < cur["end"]
            and p["taxonomy"] == cur["taxonomy"]
            and p["tag"] == cur["tag"]
            and p["unit"] == cur["unit"]
            and p["duration_days"] is not None
            and 70 <= cur["duration_days"] - p["duration_days"] <= 110
        ]
        prev = _best(same)
        if prev:
            start = date.fromisoformat(prev["end"]).toordinal() + 1
            qstart = date.fromordinal(start).isoformat()
            result = _public(
                cur,
                cur["val"] - prev["val"],
                "ytd_difference",
                [
                    {
                        "value": cur["val"],
                        "filed": cur["filed"],
                        "start": cur["start"],
                        "end": cur["end"],
                        "accession": cur["accn"],
                    },
                    {
                        "value": prev["val"],
                        "filed": prev["filed"],
                        "start": prev["start"],
                        "end": prev["end"],
                        "accession": prev["accn"],
                    },
                ],
            )
            assert result is not None
            result["start"] = qstart
            result["filed"] = max(cur["filed"], prev["filed"])
            return result
    return None


def _periods(payload: dict, as_of: str, period: str, n: int) -> list[dict]:
    rows = {key: _facts(payload, key, as_of) for key in TAGS}
    durations = [p for metric in FLOW for p in rows[metric] if p["duration_days"] is not None]
    if period == "annual":
        ends = sorted({p["end"] for p in durations if 330 <= p["duration_days"] <= 380}, reverse=True)
    else:
        ends = sorted({p["end"] for p in durations if 70 <= p["duration_days"] <= 380}, reverse=True)
    result = []
    for end in ends:
        metrics = {}
        for metric in TAGS:
            if metric in INSTANT:
                point = _best([p for p in rows[metric] if p["end"] == end])
                metrics[metric] = _public(point)
            elif period == "annual":
                metrics[metric] = _public(_yearly(rows[metric], end))
            else:
                metrics[metric] = _quarter(rows[metric], end)
        if not any(metrics[k] for k in FLOW):
            continue
        result.append({"end": end, "period": period, "metrics": metrics})
        if len(result) >= n:
            break
    return result


def _v(row: dict, name: str) -> float | None:
    p = row["metrics"].get(name)
    return p["value"] if p is not None else None


def _ratio(a: float | None, b: float | None) -> float | None:
    return (a / b) if a is not None and b is not None and b != 0 else None


def _metric(row: dict, name: str) -> dict | None:
    return row["metrics"].get(name)


def _aligned_flow_ratio(row: dict, num_key: str, den_key: str) -> float | None:
    num_m, den_m = _metric(row, num_key), _metric(row, den_key)
    if num_m is None or den_m is None:
        return None
    n_start, d_start = num_m.get("start"), den_m.get("start")
    if n_start and d_start:
        try:
            if abs((date.fromisoformat(str(n_start)) - date.fromisoformat(str(d_start))).days) > 7:
                return None
        except ValueError:
            pass
    return _ratio(num_m.get("value"), den_m.get("value"))


def _calc(row: dict) -> dict:
    m = lambda name: _v(row, name)
    ocf, capex = m("operating_cash_flow"), m("capex")
    op_inc = m("operating_income")
    da = m("depreciation_amortization")
    ebitda = (op_inc + da) if op_inc is not None and da is not None else None
    lt_debt, cash = m("long_term_debt"), m("cash")
    net_debt = (lt_debt - cash) if lt_debt is not None and cash is not None else None
    int_exp = m("interest_expense")
    interest_cov = (
        _ratio(op_inc, abs(int_exp))
        if op_inc is not None and int_exp is not None and int_exp != 0
        else None
    )
    return {
        "gross_margin": _aligned_flow_ratio(row, "gross_profit", "revenue"),
        "operating_margin": _aligned_flow_ratio(row, "operating_income", "revenue"),
        "net_margin": _aligned_flow_ratio(row, "net_income", "revenue"),
        "current_ratio": _ratio(m("current_assets"), m("current_liabilities")),
        "long_term_debt_to_equity": _ratio(lt_debt, m("equity")),
        "free_cash_flow": (ocf - capex) if ocf is not None and capex is not None else None,
        "ebitda": ebitda,
        "net_debt": net_debt,
        "interest_coverage": interest_cov,
    }


def _safe_growth(new: float | None, old: float | None) -> float | None:
    return new / old - 1 if new is not None and old is not None and old > 0 else None


class ResearchClient(EdgarClient):
    """Common gateway for analyst agents, rankers and research backtests."""

    def statements(
        self, ticker: str, *, as_of: str | None = None, period: str = "annual", limit: int = 8
    ) -> dict:
        if period not in ("annual", "quarterly"):
            raise EdgarError("period must be annual or quarterly")
        if not 1 <= limit <= 80:
            raise EdgarError("limit must be between 1 and 80")
        as_of = as_of or date.today().isoformat()
        try:
            cutoff = date.fromisoformat(as_of)
        except ValueError as ex:
            raise EdgarError("Invalid as_of: use YYYY-MM-DD") from ex
        if cutoff > date.today():
            raise EdgarError("as_of cannot be in the future")
        payload = self.companyfacts(ticker)
        rows = _periods(payload, as_of, period, limit)
        for row in rows:
            row["derived"] = _calc(row)
            row["validation"] = validate_statement(row)
            row["coverage"] = {
                "present": sum(v is not None for v in row["metrics"].values()),
                "total": len(TAGS),
            }
        cik = str(payload.get("cik", "")).zfill(10)
        return {
            "ticker": ticker.upper(),
            "cik": cik,
            "company": payload.get("entityName"),
            "as_of": as_of,
            "period": period,
            "statements": rows,
            "source": f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json",
            "caveats": [
                "SEC companyfacts contains only taxonomy-standardized concepts, not custom tags.",
                "Quarterized YTD values are arithmetic differences, not individually reported standalone quarters.",
                "Periods available as of the cutoff may include later restatements filed before that cutoff.",
                "No market-price or exchange-rate data; sector-specific comparability is not guaranteed.",
            ],
        }

    def ttm(self, ticker: str, *, as_of: str | None = None) -> dict:
        data = self.statements(ticker, as_of=as_of, period="quarterly", limit=20)
        rows = data["statements"]
        if not rows:
            return {
                **{k: v for k, v in data.items() if k != "statements"},
                "ttm": None,
                "reason": "No quarterly filings",
            }
        selected = rows[:4]
        good = len(selected) == 4
        if good:
            for recent, older in itertools.pairwise(selected):
                gap = (date.fromisoformat(recent["end"]) - date.fromisoformat(older["end"])).days
                if not 70 <= gap <= 110:
                    good = False
        flow_metrics: dict[str, Any] = {}
        for key in FLOW:
            components = [_metric(r, key) for r in selected] if good else []
            if len(components) == 4 and all(x is not None for x in components):
                flow_metrics[key] = {
                    "value": sum(x["value"] for x in components),
                    "unit": components[0]["unit"],
                    "start": components[-1]["start"],
                    "end": selected[0]["end"],
                    "filed": max(x["filed"] for x in components),
                    "derivation": "sum_four_fiscal_quarters",
                    "components": components,
                }
            else:
                flow_metrics[key] = None
        instant = {k: rows[0]["metrics"].get(k) for k in INSTANT}
        virtual = {"metrics": {**instant, **flow_metrics}}
        return {
            **{k: v for k, v in data.items() if k != "statements"},
            "ttm": {
                "end": rows[0]["end"],
                "metrics": virtual["metrics"],
                "derived": _calc(virtual),
                "complete_quarter_sequence": good,
            },
        }

    def factors(
        self,
        ticker: str,
        *,
        as_of: str | None = None,
        market_cap: float | None = None,
        price: float | None = None,
    ) -> dict:
        """Transparent raw ratios; no proprietary aggregate or implicit ranking."""
        if market_cap is not None and market_cap <= 0:
            raise EdgarError("market_cap must be positive")
        if price is not None and price <= 0:
            raise EdgarError("price must be positive")
        data = self.statements(ticker, as_of=as_of, period="annual", limit=4)
        rows = data["statements"]
        latest = rows[0] if rows else None
        prior = rows[1] if len(rows) > 1 else None
        older_3y = rows[3] if len(rows) > 3 else None
        m = lambda k: _v(latest, k) if latest else None
        derived = latest["derived"] if latest else {}
        avg_eq = (
            (m("equity") + _v(prior, "equity")) / 2
            if prior and m("equity") is not None and _v(prior, "equity") is not None
            else None
        )
        avg_assets = (
            (m("assets") + _v(prior, "assets")) / 2
            if prior and m("assets") is not None and _v(prior, "assets") is not None
            else None
        )
        pe_val = _ratio(price, m("eps_diluted"))
        if pe_val is None and market_cap is not None:
            pe_val = _ratio(market_cap, m("net_income"))
        eq_latest = m("equity")
        pb_val = _ratio(market_cap, eq_latest) if (eq_latest is not None and eq_latest > 0) else None
        ebitda_val = derived.get("ebitda")
        net_debt_val = derived.get("net_debt")
        inv_cap = (
            (eq_latest + net_debt_val)
            if eq_latest is not None and net_debt_val is not None
            else None
        )
        roic_val = (
            _ratio(m("operating_income"), inv_cap)
            if inv_cap is not None and inv_cap > 0
            else None
        )
        ev_ebitda = (
            _ratio(market_cap + net_debt_val, ebitda_val)
            if market_cap is not None and net_debt_val is not None and ebitda_val is not None and ebitda_val > 0
            else None
        )
        rev_latest = m("revenue")
        rev_3y = _v(older_3y, "revenue") if older_3y else None
        rev_cagr_3y = (
            ((rev_latest / rev_3y) ** (1.0 / 3.0) - 1.0)
            if rev_latest is not None and rev_3y is not None and rev_latest > 0 and rev_3y > 0
            else None
        )
        factors = {
            "quality": {
                "roe": _ratio(m("net_income"), avg_eq) if (avg_eq is not None and avg_eq > 0) else None,
                "roa": _ratio(m("net_income"), avg_assets) if (avg_assets is not None and avg_assets > 0) else None,
                "roic": roic_val,
                "operating_margin": derived.get("operating_margin"),
                "net_margin": derived.get("net_margin"),
                "free_cash_flow_margin": _ratio(derived.get("free_cash_flow"), m("revenue")),
                "current_ratio": derived.get("current_ratio"),
                "long_term_debt_to_equity": derived.get("long_term_debt_to_equity"),
                "interest_coverage": derived.get("interest_coverage"),
                "net_debt": net_debt_val,
                "ebitda": ebitda_val,
            },
            "growth": {
                "revenue_yoy": _safe_growth(m("revenue"), _v(prior, "revenue") if prior else None),
                "revenue_cagr_3y": rev_cagr_3y,
                "net_income_yoy": _safe_growth(
                    m("net_income"), _v(prior, "net_income") if prior else None
                ),
                "eps_diluted_yoy": _safe_growth(
                    m("eps_diluted"), _v(prior, "eps_diluted") if prior else None
                ),
            },
            "value": {
                "earnings_yield": _ratio(m("net_income"), market_cap),
                "free_cash_flow_yield": _ratio(derived.get("free_cash_flow"), market_cap),
                "book_to_market": _ratio(eq_latest, market_cap) if (eq_latest is not None and eq_latest > 0) else None,
                "pe": pe_val,
                "pb": pb_val,
                "ev_ebitda": ev_ebitda,
            },
        }
        return {
            "ticker": ticker.upper(),
            "as_of": data["as_of"],
            "company": data["company"],
            "latest_period_end": latest["end"] if latest else None,
            "prior_period_end": prior["end"] if prior else None,
            "factors": factors,
            "inputs": {
                "market_cap": market_cap,
                "price": price,
                "source": "caller-supplied; must be point-in-time at as_of",
            },
            "note": "Raw ratios, not a sector-normalized score. No historical prices are downloaded.",
            "source": data["source"],
        }

    def screen(
        self,
        tickers: list[str],
        *,
        as_of: str | None = None,
        sort_by: str = "quality.roe",
        descending: bool = True,
    ) -> dict:
        if not tickers or len(tickers) > 100:
            raise EdgarError("tickers must contain between 1 and 100 symbols")
        if sort_by not in {
            "quality.roe",
            "quality.roa",
            "quality.operating_margin",
            "quality.net_margin",
            "quality.free_cash_flow_margin",
            "quality.current_ratio",
            "quality.long_term_debt_to_equity",
            "growth.revenue_yoy",
            "growth.net_income_yoy",
            "growth.eps_diluted_yoy",
        }:
            raise EdgarError("Unsupported sort_by; value factors require caller-provided market data")
        category, field = sort_by.split(".")
        observations, errors = [], {}
        for ticker in dict.fromkeys(t.strip().upper() for t in tickers):
            try:
                f = self.factors(ticker, as_of=as_of)
                observations.append(
                    {
                        "ticker": ticker,
                        "latest_period_end": f["latest_period_end"],
                        "value": f["factors"][category][field],
                    }
                )
            except EdgarError as exc:
                errors[ticker] = str(exc)
        observations.sort(
            key=lambda x: (
                x["value"] is None,
                -(x["value"])
                if descending and x["value"] is not None
                else (x["value"] if x["value"] is not None else 0),
            )
        )
        return {
            "as_of": as_of or date.today().isoformat(),
            "sort_by": sort_by,
            "descending": descending,
            "results": observations,
            "errors": errors,
            "warning": "User-provided ticker universe; NOT survivorship-bias-free for historical backtests.",
        }
