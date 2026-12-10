"""Deterministic financial, multi-horizon sentiment, and contradiction calculator.

Follows MDQuantLab P03 (Calculator Adapter + Contradiction Detector): all numeric metrics,
horizon aggregations, and cross-source conflict checks are computed deterministically in Python.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from newsagent.fundamentals.market_data import MarketSnapshot

HORIZON_ORDER = ("short", "medium", "long", "historical")
HORIZON_LABELS = {
    "short": "Breve termine (0-7 giorni)",
    "medium": "Medio termine (8-90 giorni)",
    "long": "Lungo termine (91-365 giorni)",
    "historical": "Storico (>365 giorni)",
}


def _parse_dt(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
    if isinstance(value, str) and value.strip():
        try:
            dt = datetime.fromisoformat(value)
            return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)
        except ValueError:
            return None
    return None


def classify_horizon(published_at: Any, now: datetime) -> str:
    dt = _parse_dt(published_at)
    if dt is None:
        return "short"
    age = now - dt
    if age <= timedelta(days=7):
        return "short"
    if age <= timedelta(days=90):
        return "medium"
    if age <= timedelta(days=365):
        return "long"
    return "historical"


def _summarize_bucket(items: list[Mapping[str, Any]], label: str) -> dict[str, Any]:
    sentiments: list[float] = []
    weighted_num = 0.0
    weighted_den = 0.0
    pos = neg = neu = 0
    sources: Counter[str] = Counter()
    entities: Counter[str] = Counter()

    for art in items:
        src = str(art.get("source_domain") or "unknown")
        sources[src] += 1
        for ent in art.get("entities") or []:
            val = ent.get("value") if isinstance(ent, Mapping) else getattr(ent, "value", None)
            if val:
                entities[str(val)] += 1
        s = art.get("sentiment")
        if isinstance(s, (int, float)):
            sf = float(s)
            sentiments.append(sf)
            if sf >= 0.15:
                pos += 1
            elif sf <= -0.15:
                neg += 1
            else:
                neu += 1
            rel = art.get("relevance")
            w = float(rel) if isinstance(rel, (int, float)) and rel > 0 else 1.0
            weighted_num += sf * w
            weighted_den += w

    avg_s = (sum(sentiments) / len(sentiments)) if sentiments else None
    w_avg_s = (weighted_num / weighted_den) if weighted_den > 0 else None
    return {
        "label": label,
        "article_count": len(items),
        "scored_count": len(sentiments),
        "avg_sentiment": round(avg_s, 4) if avg_s is not None else None,
        "weighted_sentiment": round(w_avg_s, 4) if w_avg_s is not None else None,
        "positive_count": pos,
        "neutral_count": neu,
        "negative_count": neg,
        "top_sources": [{"domain": d, "count": c} for d, c in sources.most_common(5)],
        "top_entities": [{"entity": e, "count": c} for e, c in entities.most_common(8)],
    }


def compute_horizon_sentiment(
    articles: Sequence[Mapping[str, Any]],
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Aggregate news sentiment & volume across short, medium, long, and historical horizons."""
    ref = now or datetime.now(UTC)
    buckets: dict[str, list[Mapping[str, Any]]] = {h: [] for h in HORIZON_ORDER}
    for art in articles:
        ts = art.get("published_at") or art.get("ingested_at")
        buckets[classify_horizon(ts, ref)].append(art)

    horizons = {
        h: _summarize_bucket(buckets[h], HORIZON_LABELS[h]) for h in HORIZON_ORDER
    }
    overall = _summarize_bucket(list(articles), "Totale disponibile")
    short_s = horizons["short"]["avg_sentiment"]
    med_s = horizons["medium"]["avg_sentiment"]
    long_s = horizons["long"]["avg_sentiment"]

    momentum_short_vs_medium = (
        round(short_s - med_s, 4) if short_s is not None and med_s is not None else None
    )
    momentum_medium_vs_long = (
        round(med_s - long_s, 4) if med_s is not None and long_s is not None else None
    )

    return {
        "as_of": ref.isoformat(),
        "overall": overall,
        "horizons": horizons,
        "momentum": {
            "short_vs_medium": momentum_short_vs_medium,
            "medium_vs_long": momentum_medium_vs_long,
        },
    }


def resolve_market_inputs(
    market: MarketSnapshot | None,
    ttm_data: dict[str, Any] | None,
    annual_rows: list[dict[str, Any]] | None = None,
    quarterly_rows: list[dict[str, Any]] | None = None,
) -> tuple[float | None, float | None, str]:
    """Determine price and market_cap with explicit provenance across TTM/annual/quarterly."""
    price = market.price if market else None
    market_cap = market.market_cap if market else None
    source = market.source if market else "unavailable"

    if market_cap is None and price is not None:
        shares: float | None = None
        candidates = [
            ((ttm_data or {}).get("ttm") or {}).get("metrics"),
            (quarterly_rows[0].get("metrics") if quarterly_rows else None),
            (annual_rows[0].get("metrics") if annual_rows else None),
        ]
        for metrics_dict in candidates:
            if not isinstance(metrics_dict, Mapping):
                continue
            sh_obj = metrics_dict.get("shares_diluted")
            if isinstance(sh_obj, Mapping) and isinstance(sh_obj.get("value"), (int, float)):
                val = float(sh_obj["value"])
                if val > 0:
                    shares = val
                    break
        if shares is None and market and isinstance(market.shares_outstanding, (int, float)) and market.shares_outstanding > 0:
            shares = float(market.shares_outstanding)
        if shares is not None:
            market_cap = price * shares
            source = f"{source}+edgar_diluted_shares_est"

    return price, market_cap, source


def detect_contradictions(
    *,
    factors: dict[str, Any] | None,
    sentiment_summary: dict[str, Any],
    market: MarketSnapshot | None = None,
) -> list[dict[str, str]]:
    """Deterministic cross-check between fundamentals, multi-horizon sentiment, and price action."""
    conflicts: list[dict[str, str]] = []
    overall_s = (sentiment_summary.get("overall") or {}).get("avg_sentiment")
    horizons = sentiment_summary.get("horizons") or {}
    short_s = (horizons.get("short") or {}).get("avg_sentiment")
    med_s = (horizons.get("medium") or {}).get("avg_sentiment")

    if short_s is not None and med_s is not None and abs(short_s - med_s) >= 0.35:
        direction = "miglioramento" if short_s > med_s else "deterioramento"
        conflicts.append(
            {
                "type": "horizon_sentiment_divergence",
                "severity": "medium",
                "description": (
                    f"Divergenza di sentiment tra breve ({short_s:+.2f}) e medio termine "
                    f"({med_s:+.2f}): segnale di {direction} narrativo."
                ),
            }
        )

    f_dict = (factors or {}).get("factors") or {}
    growth = f_dict.get("growth") or {}
    quality = f_dict.get("quality") or {}
    rev_yoy = growth.get("revenue_yoy")
    ni_yoy = growth.get("net_income_yoy")
    op_margin = quality.get("operating_margin")
    debt_eq = quality.get("long_term_debt_to_equity")
    curr_ratio = quality.get("current_ratio")

    if overall_s is not None and rev_yoy is not None:
        if overall_s >= 0.25 and rev_yoy <= -0.05:
            conflicts.append(
                {
                    "type": "bullish_news_vs_contracting_revenue",
                    "severity": "high",
                    "description": (
                        f"Sentiment news positivo ({overall_s:+.2f}) ma ricavi YoY in contrazione "
                        f"({rev_yoy:+.1%}). Verificare se il mercato sta prezzando un turnaround."
                    ),
                }
            )
        elif overall_s <= -0.25 and rev_yoy >= 0.10 and (op_margin is None or op_margin > 0.05):
            conflicts.append(
                {
                    "type": "bearish_news_vs_growing_fundamentals",
                    "severity": "high",
                    "description": (
                        f"Sentiment news negativo ({overall_s:+.2f}) nonostante crescita ricavi YoY "
                        f"({rev_yoy:+.1%}). Possibile evento temporaneo o rischio regolatorio/legale."
                    ),
                }
            )

    if overall_s is not None and ni_yoy is not None and overall_s >= 0.25 and ni_yoy <= -0.15:
        conflicts.append(
            {
                "type": "bullish_news_vs_earnings_drop",
                "severity": "medium",
                "description": (
                    f"Sentiment positivo ({overall_s:+.2f}) in contrasto con calo utile netto YoY "
                    f"({ni_yoy:+.1%})."
                ),
            }
        )

    if short_s is not None and short_s >= 0.2 and (
        (debt_eq is not None and debt_eq > 2.0) or (curr_ratio is not None and curr_ratio < 1.0)
    ):
        conflicts.append(
            {
                "type": "bullish_narrative_vs_balance_sheet_stress",
                "severity": "medium",
                "description": (
                    "Sentiment di breve positivo ma struttura finanziaria tesa "
                    f"(Debt/Equity={debt_eq if debt_eq is not None else 'n/d'}, "
                    f"Current Ratio={curr_ratio if curr_ratio is not None else 'n/d'})."
                ),
            }
        )

    if market and market.returns:
        ret_1m = market.returns.get("1m")
        if ret_1m is not None and overall_s is not None:
            if ret_1m <= -0.15 and overall_s >= 0.2:
                conflicts.append(
                    {
                        "type": "price_drawdown_vs_positive_news",
                        "severity": "medium",
                        "description": (
                            f"Prezzo in calo nell'ultimo mese ({ret_1m:+.1%}) nonostante sentiment "
                            f"news positivo ({overall_s:+.2f})."
                        ),
                    }
                )
            elif ret_1m >= 0.15 and overall_s <= -0.2:
                conflicts.append(
                    {
                        "type": "price_rally_vs_negative_news",
                        "severity": "medium",
                        "description": (
                            f"Prezzo in rialzo nell'ultimo mese ({ret_1m:+.1%}) nonostante sentiment "
                            f"news negativo ({overall_s:+.2f})."
                        ),
                    }
                )

    return conflicts
