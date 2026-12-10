"""A local stdio MCP server that proxies selected Newsagent operations.

The bridge deliberately talks only to a loopback Newsagent API by default. This keeps an
agent's MCP configuration free of credentials and prevents an accidentally configured remote
endpoint from receiving article data.
"""

import os
from collections.abc import Mapping
from datetime import date as _date
from typing import Any
from urllib.parse import urlsplit

import httpx
from newsagent.api.stock_research import (
    FilingDiscoverRequest,
    NewsAnalyzeRequest,
    StockDiscussRequest,
    StockReportRequest,
    StockResearchEngine,
    normalize_ticker,
    search_equities,
)
from newsagent.common.settings import get_settings

from mcp.server.mcpserver import MCPServer

_LOCAL_HOSTS = frozenset({"127.0.0.1", "::1", "localhost", "localhost.localdomain"})
_DEFAULT_API_URL = "http://127.0.0.1:8080"


class NewsagentClient:
    """Small, deliberately scoped client for the local Newsagent API."""

    def __init__(
        self,
        api_url: str,
        api_key: str = "",
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        parsed = urlsplit(api_url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("NEWSAGENT_API_URL must be an absolute HTTP URL")
        if parsed.hostname not in _LOCAL_HOSTS and os.getenv("NEWSAGENT_MCP_ALLOW_REMOTE") != "1":
            raise ValueError("NEWSAGENT_API_URL must use localhost unless remote access is enabled")
        self.api_url = api_url.rstrip("/")
        self.api_key = api_key
        self.transport = transport

    async def request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
    ) -> Any:
        headers = {"X-API-Key": self.api_key} if self.api_key else {}
        async with httpx.AsyncClient(
            base_url=self.api_url,
            headers=headers,
            timeout=15,
            transport=self.transport,
        ) as client:
            response = await client.request(method, path, params=params, json=body)
        if response.status_code >= 400:
            # Do not pass response details to an agent: they may contain deployment information.
            raise RuntimeError(f"Newsagent API request failed ({response.status_code})")
        return response.json() if response.content else None


def _client_from_environment() -> NewsagentClient:
    return NewsagentClient(
        os.getenv("NEWSAGENT_API_URL", _DEFAULT_API_URL),
        os.getenv("NEWSAGENT_MCP_API_KEY", ""),
    )


def _source_summary(source: Mapping[str, Any]) -> dict[str, Any]:
    """Never return source configuration, which may contain an imported feed token."""
    return {key: value for key, value in source.items() if key != "config"}


mcp = MCPServer(
    name="newsagent",
    title="Newsagent",
    description="Local operations bridge for the Newsagent feed and topic manager.",
    instructions=(
        "Use read tools before changing a topic. For stock research, all numbers, fundamentals, "
        "validation checks, sentiment scores, and filing excerpts are computed deterministically by "
        "this server: reason directly over the returned data, passages, and sources with your own "
        "LLM (use_llm defaults to False so you don't wait on an external local LLM). Article links "
        "point to the original source."
    ),
)


@mcp.tool(description="List the most recent collected news articles, optionally for one topic.")
async def list_articles(topic_id: str | None = None, limit: int = 20) -> list[dict[str, Any]]:
    if not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")
    params: dict[str, Any] = {"limit": limit}
    if topic_id:
        params["topic_id"] = topic_id
    return await _client_from_environment().request("GET", "/articles", params=params)


@mcp.tool(description="Show the current health of the Newsagent API and its dependencies.")
async def scraper_status() -> dict[str, Any]:
    client = _client_from_environment()
    return {
        "health": await client.request("GET", "/health"),
        "ready": await client.request("GET", "/ready"),
    }


@mcp.tool(description="List accessible monitoring topics and their current lifecycle status.")
async def list_topics() -> list[dict[str, Any]]:
    return await _client_from_environment().request("GET", "/v1/topics")


@mcp.tool(description="Get a topic, including its active profile and scheduling details.")
async def get_topic(topic_id: str) -> dict[str, Any]:
    return await _client_from_environment().request("GET", f"/v1/topics/{topic_id}")


@mcp.tool(
    description="List source metadata and health status without exposing source configuration."
)
async def list_sources(status: str | None = None) -> list[dict[str, Any]]:
    params = {"status": status} if status else None
    sources = await _client_from_environment().request("GET", "/v1/sources", params=params)
    return [_source_summary(source) for source in sources]


@mcp.tool(
    description=(
        "Create a monitoring topic. This starts profile generation and later scheduled collection; "
        "call it only after explicit user confirmation."
    )
)
async def create_topic(
    subject: str,
    report_every: str = "1d",
    report_tz: str = "Europe/Rome",
) -> dict[str, Any]:
    return await _client_from_environment().request(
        "POST",
        "/v1/topics",
        body={"subject": subject, "report_every": report_every, "report_tz": report_tz},
    )


def _standalone_engine() -> StockResearchEngine:
    return StockResearchEngine(engine=None, settings=get_settings())


def _use_standalone() -> bool:
    return os.getenv("NEWSAGENT_MCP_STANDALONE", "").strip() == "1"


@mcp.tool(
    description=(
        "Generate a complete multi-horizon stock research report combining SEC EDGAR "
        "fundamentals, market prices/returns, multi-horizon news sentiment, and contradictions."
    )
)
async def stock_report(
    ticker: str,
    as_of: str | None = None,
    include_live_news: bool = True,
    llm_model: str | None = None,
    llm_api_base: str | None = None,
) -> dict[str, Any]:
    symbol = normalize_ticker(ticker)
    body: dict[str, Any] = {"include_live_news": include_live_news}
    if as_of:
        body["as_of"] = as_of
    if llm_model:
        body["llm_model"] = llm_model
    if llm_api_base:
        body["llm_api_base"] = llm_api_base
    if not _use_standalone():
        try:
            return await _client_from_environment().request(
                "POST", f"/v1/stocks/{symbol}/report", body=body
            )
        except (httpx.HTTPError, OSError):
            pass
    return await _standalone_engine().generate_report(
        symbol,
        StockReportRequest(
            as_of=_date.fromisoformat(as_of) if as_of else None,
            include_live_news=include_live_news,
            llm_model=llm_model,
            llm_api_base=llm_api_base,
        ),
    )


@mcp.tool(
    description=(
        "Fetch point-in-time SEC EDGAR financial statements, TTM metrics, and Quality/Growth/Value "
        "factors for a stock ticker."
    )
)
async def stock_fundamentals(
    ticker: str,
    as_of: str | None = None,
    period: str = "annual",
    limit: int = 5,
) -> dict[str, Any]:
    symbol = normalize_ticker(ticker)
    params: dict[str, Any] = {"period": period, "limit": limit}
    if as_of:
        params["as_of"] = as_of
    if not _use_standalone():
        try:
            return await _client_from_environment().request(
                "GET", f"/v1/stocks/{symbol}/fundamentals", params=params
            )
        except (httpx.HTTPError, OSError):
            pass
    report = await _standalone_engine().generate_report(
        symbol,
        StockReportRequest(
            as_of=_date.fromisoformat(as_of) if as_of else None,
            annual_limit=limit if period == "annual" else 5,
            quarterly_limit=limit if period == "quarterly" else 12,
            include_live_news=False,
            use_llm=False,
        ),
    )
    return {
        "ticker": report["ticker"],
        "company": report["company"],
        "as_of": report["as_of"],
        "market": report["market"],
        "fundamentals": report["fundamentals"],
    }


@mcp.tool(
    description=(
        "Discuss a stock report and dynamically expand research (news, fundamentals, or horizon). "
        "Defaults to use_llm=False so the MCP client (Codex/Claude) reasons directly over the "
        "returned deterministic synthesis, filing passages, and critical news."
    )
)
async def stock_discuss(
    ticker: str,
    question: str,
    expand_scope: str = "auto",
    use_llm: bool = False,
    llm_model: str | None = None,
    llm_api_base: str | None = None,
) -> dict[str, Any]:
    symbol = normalize_ticker(ticker)
    body: dict[str, Any] = {
        "question": question,
        "expand_scope": expand_scope,
        "use_llm": use_llm,
    }
    if llm_model:
        body["llm_model"] = llm_model
    if llm_api_base:
        body["llm_api_base"] = llm_api_base
    if not _use_standalone():
        try:
            return await _client_from_environment().request(
                "POST", f"/v1/stocks/{symbol}/discuss", body=body
            )
        except (httpx.HTTPError, OSError):
            pass
    return await _standalone_engine().discuss(
        symbol,
        StockDiscussRequest(
            question=question,
            expand_scope=expand_scope,
            use_llm=use_llm,
            llm_model=llm_model,
            llm_api_base=llm_api_base,
        ),
    )


@mcp.tool(
    description=(
        "Search equities/ETFs by company commercial name or ticker (e.g. 'Eni' -> 'ENI.MI', "
        "'Google' -> 'GOOGL')."
    )
)
async def stock_search(query: str, limit: int = 8) -> dict[str, Any]:
    if not 1 <= limit <= 20:
        raise ValueError("limit must be between 1 and 20")
    if not _use_standalone():
        try:
            return await _client_from_environment().request(
                "GET", "/v1/stocks/search", params={"q": query, "limit": limit}
            )
        except (httpx.HTTPError, OSError):
            pass
    return {"query": query, "results": await search_equities(query, limit=limit)}


@mcp.tool(
    description=(
        "List locally archived official filings (SEC EDGAR, ESEF, Investor Relations PDFs/HTML) "
        "and their deterministic summary for a stock ticker."
    )
)
async def stock_filings_list(ticker: str) -> dict[str, Any]:
    symbol = normalize_ticker(ticker)
    if not _use_standalone():
        try:
            return await _client_from_environment().request(
                "GET", f"/v1/stocks/{symbol}/filings"
            )
        except (httpx.HTTPError, OSError):
            pass
    return _standalone_engine().list_filings(symbol)


@mcp.tool(
    description=(
        "Discover, download, extract, and return key passages from official SEC EDGAR, ESEF, and "
        "Investor Relations filings/reports. Defaults to use_llm=False so Codex/Claude can analyze "
        "the extracted passages directly."
    )
)
async def stock_filings_discover(
    ticker: str,
    ir_url: str | None = None,
    max_downloads: int = 5,
    use_llm: bool = False,
    llm_model: str | None = None,
    llm_api_base: str | None = None,
) -> dict[str, Any]:
    symbol = normalize_ticker(ticker)
    body: dict[str, Any] = {"max_downloads": max_downloads, "use_llm": use_llm}
    if ir_url:
        body["ir_url"] = ir_url
    if llm_model:
        body["llm_model"] = llm_model
    if llm_api_base:
        body["llm_api_base"] = llm_api_base
    if not _use_standalone():
        try:
            return await _client_from_environment().request(
                "POST", f"/v1/stocks/{symbol}/filings/discover", body=body
            )
        except (httpx.HTTPError, OSError):
            pass
    return await _standalone_engine().discover_and_analyze_filings(
        symbol,
        FilingDiscoverRequest(
            ir_url=ir_url,
            max_downloads=max_downloads,
            use_llm=use_llm,
            llm_model=llm_model,
            llm_api_base=llm_api_base,
        ),
    )


@mcp.tool(
    description=(
        "Search relevant passages inside locally archived official filings (SEC EDGAR, ESEF, IR "
        "PDFs/HTML) for a stock ticker and query."
    )
)
async def stock_filings_search(ticker: str, query: str, limit: int = 5) -> dict[str, Any]:
    if not 1 <= limit <= 15:
        raise ValueError("limit must be between 1 and 15")
    symbol = normalize_ticker(ticker)
    passages = _standalone_engine()._archive.search_passages(symbol, query, limit=limit)
    return {"ticker": symbol, "query": query, "passages": passages}


@mcp.tool(
    description=(
        "Summarize a specific stock news article in the requested language (it/en) and explain "
        "whether it is positive, negative, or neutral."
    )
)
async def stock_news_analyze(
    title: str,
    url: str | None = None,
    summary: str | None = None,
    ticker: str | None = None,
    lang: str = "it",
    llm_model: str | None = None,
    llm_api_base: str | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {"title": title, "lang": lang}
    if url:
        body["url"] = url
    if summary:
        body["summary"] = summary
    if ticker:
        body["ticker"] = normalize_ticker(ticker)
    if llm_model:
        body["llm_model"] = llm_model
    if llm_api_base:
        body["llm_api_base"] = llm_api_base
    if not _use_standalone():
        try:
            return await _client_from_environment().request(
                "POST", "/v1/stocks/news/analyze", body=body
            )
        except (httpx.HTTPError, OSError):
            pass
    return await _standalone_engine().analyze_news_item(
        NewsAnalyzeRequest(
            title=title,
            url=url,
            summary=summary,
            ticker=normalize_ticker(ticker) if ticker else None,
            lang=lang,
            llm_model=llm_model,
            llm_api_base=llm_api_base,
        )
    )
