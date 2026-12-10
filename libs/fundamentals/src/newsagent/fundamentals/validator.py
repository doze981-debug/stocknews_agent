"""Deterministic Financial Validation Engine.

Validates accounting identities, period alignment, negative-denominator guards,
and assigns explicit verification states to financial statements and reports.
"""

from __future__ import annotations

from datetime import date
from typing import Any


def _metric_val(row: dict[str, Any] | None, name: str) -> float | None:
    if not row:
        return None
    m = (row.get("metrics") or {}).get(name)
    if isinstance(m, dict):
        v = m.get("value")
        return float(v) if isinstance(v, (int, float)) else None
    return None


def _metric_dates(row: dict[str, Any], name: str) -> tuple[str | None, str | None]:
    m = (row.get("metrics") or {}).get(name)
    if isinstance(m, dict):
        return m.get("start"), m.get("end")
    return None, None


def validate_statement(row: dict[str, Any], *, tolerance: float = 0.02) -> dict[str, Any]:
    """Validate a single annual or quarterly statement row.

    Checks:
    1. Accounting identity: ``abs(assets - (liabilities + equity)) / assets <= tolerance``
    2. Period alignment: flow metrics share compatible ``start`` and ``end`` dates.
    3. Equity sign guard: flags negative equity so ROE/P-B consumers abstain.
    """
    metrics = row.get("metrics") or {}
    warnings: list[str] = []

    assets = _metric_val(row, "assets")
    liabilities = _metric_val(row, "liabilities")
    equity = _metric_val(row, "equity")

    accounting_identity_ok: bool | None = None
    identity_diff_pct: float | None = None
    if assets is not None and liabilities is not None and equity is not None and assets > 0:
        diff_pct = abs(assets - (liabilities + equity)) / assets
        identity_diff_pct = round(diff_pct, 6)
        accounting_identity_ok = diff_pct <= tolerance
        if not accounting_identity_ok:
            warnings.append(
                f"accounting_identity_mismatch: diff={diff_pct:.2%} > {tolerance:.0%}"
            )

    if equity is not None and equity <= 0:
        warnings.append("negative_or_zero_equity")

    # Period alignment across flow metrics (start/end consistency)
    flow_starts: list[tuple[str, date]] = []
    flow_ends: set[str] = set()
    for name in ("revenue", "gross_profit", "operating_income", "net_income", "operating_cash_flow", "capex"):
        m_obj = metrics.get(name)
        if not isinstance(m_obj, dict) or m_obj.get("value") is None:
            continue
        st, en = m_obj.get("start"), m_obj.get("end")
        if en:
            flow_ends.add(str(en))
        if st:
            try:
                flow_starts.append((name, date.fromisoformat(str(st))))
            except ValueError:
                pass

    period_aligned: bool | None = None
    if len(flow_ends) > 1:
        period_aligned = False
        warnings.append(f"period_end_mismatch: {sorted(flow_ends)}")
    elif len(flow_starts) >= 2:
        ref_date = flow_starts[0][1]
        mismatched = [
            name for name, d in flow_starts[1:] if abs((d - ref_date).days) > 7
        ]
        if mismatched:
            period_aligned = False
            warnings.append(f"period_start_mismatch: {','.join(mismatched)}")
        else:
            period_aligned = True
    elif flow_starts or flow_ends:
        period_aligned = True

    present_count = sum(
        1 for m in metrics.values() if isinstance(m, dict) and m.get("value") is not None
    )

    if present_count == 0:
        status = "missing"
    elif accounting_identity_ok is False or period_aligned is False:
        status = "unverified"
    elif accounting_identity_ok is True and period_aligned is True:
        status = "verified"
    else:
        status = "partial"

    return {
        "status": status,
        "accounting_identity_ok": accounting_identity_ok,
        "accounting_identity_diff_pct": identity_diff_pct,
        "period_aligned": period_aligned,
        "warnings": warnings,
    }


def validate_report_fundamentals(
    *,
    annual_rows: list[dict[str, Any]],
    quarterly_rows: list[dict[str, Any]],
    fundamentals_source: str,
    edgar_error: str | None = None,
) -> dict[str, Any]:
    """Build report-level validation summary and explicit data state provenance."""
    latest_annual = annual_rows[0] if annual_rows else None
    latest_quarterly = quarterly_rows[0] if quarterly_rows else None

    annual_val = (
        latest_annual.get("validation") or validate_statement(latest_annual)
        if latest_annual
        else None
    )
    quarterly_val = (
        latest_quarterly.get("validation") or validate_statement(latest_quarterly)
        if latest_quarterly
        else None
    )

    warnings: list[str] = []
    if annual_val:
        warnings.extend(f"annual:{w}" for w in annual_val.get("warnings", []))
    if quarterly_val:
        warnings.extend(f"quarterly:{w}" for w in quarterly_val.get("warnings", []))

    statuses = [v["status"] for v in (annual_val, quarterly_val) if v]
    if not statuses or edgar_error:
        overall_status = "unavailable"
    elif "unverified" in statuses:
        overall_status = "unverified"
    elif all(s == "verified" for s in statuses):
        overall_status = "verified"
    else:
        overall_status = "partial"

    return {
        "status": overall_status,
        "source": fundamentals_source,
        "annual_latest": annual_val,
        "quarterly_latest": quarterly_val,
        "warnings": warnings,
        "data_states": {
            "raw_facts": "acquired" if statuses else "unavailable",
            "standardized_metrics": "normalized" if statuses else "unavailable",
            "accounting_checks": overall_status,
            "derived_ratios": "calculated" if statuses else "unavailable",
        },
    }
