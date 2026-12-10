"""Point-in-time SEC EDGAR fundamentals, market data adapter, and deterministic calculators."""

from newsagent.fundamentals.calculator import (
    HORIZON_LABELS,
    HORIZON_ORDER,
    classify_horizon,
    compute_horizon_sentiment,
    detect_contradictions,
    resolve_market_inputs,
)
from newsagent.fundamentals.decision_model import NewsDecisionModel
from newsagent.fundamentals.edgar_core import FORMS, INSTANT, TAGS, EdgarClient, EdgarError
from newsagent.fundamentals.edgar_research import ResearchClient
from newsagent.fundamentals.market_data import MarketDataAdapter, MarketSnapshot, parse_yahoo_chart
from newsagent.fundamentals.validator import validate_report_fundamentals, validate_statement
from newsagent.fundamentals.yahoo_fundamentals import (
    YahooFundamentalsClient,
    parse_yahoo_timeseries,
)

__all__ = [
    "FORMS",
    "HORIZON_LABELS",
    "HORIZON_ORDER",
    "INSTANT",
    "TAGS",
    "EdgarClient",
    "EdgarError",
    "MarketDataAdapter",
    "MarketSnapshot",
    "NewsDecisionModel",
    "ResearchClient",
    "YahooFundamentalsClient",
    "classify_horizon",
    "compute_horizon_sentiment",
    "detect_contradictions",
    "parse_yahoo_chart",
    "parse_yahoo_timeseries",
    "resolve_market_inputs",
    "validate_report_fundamentals",
    "validate_statement",
]
