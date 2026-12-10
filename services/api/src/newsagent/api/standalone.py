"""Standalone FastAPI server & CLI for Stock Research (no Postgres or Redis required).

Run with:
    python -m newsagent.api.standalone --host 127.0.0.1 --port 8081
"""

from __future__ import annotations

import argparse
from datetime import date as _date
from pathlib import Path
from typing import Any, Literal

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from newsagent.api.stock_research import (
    FilingDiscoverRequest,
    NewsAnalyzeRequest,
    StockDiscussRequest,
    StockReportRequest,
    StockResearchEngine,
    normalize_ticker,
    search_equities,
)
from newsagent.common.settings import Settings, get_settings

_DASHBOARD_DIR = Path(__file__).parent / "static" / "dashboard"
_DASHBOARD_INDEX = _DASHBOARD_DIR / "index.html"


def _is_chat_model(name: str) -> bool:
    low = name.lower()
    return not any(tok in low for tok in ("embed", "bge-", "nomic"))


async def detect_local_llms(settings: Settings) -> dict[str, Any]:
    """Probe local Ollama (11434) and LM Studio (1234) endpoints (host or Docker bridge)."""
    ollama_models: list[str] = []
    lmstudio_models: list[str] = []

    ollama_bases = []
    if settings.llm_api_base and "11434" in settings.llm_api_base:
        ollama_bases.append(settings.llm_api_base.rstrip("/"))
    ollama_bases.extend(["http://127.0.0.1:11434", "http://host.docker.internal:11434"])

    lms_bases = ["http://127.0.0.1:1234/v1", "http://host.docker.internal:1234/v1"]

    async with httpx.AsyncClient(timeout=1.5) as client:
        for base in dict.fromkeys(ollama_bases):
            try:
                r = await client.get(f"{base}/api/tags")
                if r.status_code == 200:
                    ollama_models = [
                        f"ollama/{m['name']}"
                        for m in (r.json().get("models") or [])
                        if isinstance(m, dict) and m.get("name") and _is_chat_model(m["name"])
                    ]
                    if ollama_models:
                        break
            except (httpx.HTTPError, ValueError):
                pass

        for base in dict.fromkeys(lms_bases):
            try:
                r = await client.get(f"{base}/models")
                if r.status_code == 200:
                    lmstudio_models = [
                        f"lmstudio/{m['id']}"
                        for m in (r.json().get("data") or [])
                        if isinstance(m, dict) and m.get("id") and _is_chat_model(m["id"])
                    ]
                    if lmstudio_models:
                        break
            except (httpx.HTTPError, ValueError):
                pass

    return {
        "configured_model": settings.llm_model,
        "configured_api_base": settings.llm_api_base,
        "ollama": {"available": bool(ollama_models), "models": ollama_models},
        "lmstudio": {"available": bool(lmstudio_models), "models": lmstudio_models},
    }


def create_standalone_app(
    settings: Settings | None = None,
    *,
    stock_engine: StockResearchEngine | None = None,
) -> FastAPI:
    cfg = settings or get_settings()
    engine = stock_engine or StockResearchEngine(engine=None, settings=cfg)

    app = FastAPI(title="StockNews Agent Standalone", version="0.2.0")
    if _DASHBOARD_DIR.is_dir():
        app.mount("/dashboard", StaticFiles(directory=str(_DASHBOARD_DIR)), name="dashboard")

    @app.get("/", include_in_schema=False)
    async def root():
        if _DASHBOARD_INDEX.is_file():
            return FileResponse(str(_DASHBOARD_INDEX))
        return {"status": "ok", "mode": "standalone"}

    @app.get("/health")
    @app.get("/ready")
    async def health() -> dict[str, str]:
        return {"status": "ok", "mode": "standalone"}

    # Lightweight empty stubs so the shared Dashboard loads cleanly without Postgres/Redis.
    @app.get("/articles")
    async def list_articles_stub() -> list[dict[str, Any]]:
        return []

    @app.get("/v1/topics")
    async def list_topics_stub() -> list[dict[str, Any]]:
        return []

    @app.get("/v1/sources")
    async def list_sources_stub() -> list[dict[str, Any]]:
        return []

    @app.get("/v1/stocks/llm/status")
    async def llm_status() -> dict[str, Any]:
        return await detect_local_llms(cfg)

    @app.get("/v1/stocks/search")
    async def stock_search(
        q: str = Query(..., min_length=1, max_length=80),
        limit: int = Query(8, ge=1, le=15),
    ) -> list[dict[str, str]]:
        return await search_equities(q, limit=limit)

    @app.post("/v1/stocks/{ticker}/report")
    async def stock_report(
        ticker: str, body: StockReportRequest | None = None
    ) -> dict[str, Any]:
        try:
            symbol = normalize_ticker(ticker)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return await engine.generate_report(symbol, body or StockReportRequest())

    @app.post("/v1/stocks/{ticker}/discuss")
    async def stock_discuss(ticker: str, body: StockDiscussRequest) -> dict[str, Any]:
        try:
            symbol = normalize_ticker(ticker)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return await engine.discuss(symbol, body)

    @app.get("/v1/stocks/{ticker}/fundamentals")
    async def stock_fundamentals(
        ticker: str,
        as_of: str | None = None,
        period: Literal["annual", "quarterly"] = "annual",
        limit: int = Query(5, ge=1, le=40),
    ) -> dict[str, Any]:
        try:
            symbol = normalize_ticker(ticker)
            parsed_as_of = _date.fromisoformat(as_of) if as_of else None
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        report = await engine.generate_report(
            symbol,
            StockReportRequest(
                as_of=parsed_as_of,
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

    @app.get("/v1/stocks/{ticker}/filings")
    async def list_stock_filings(ticker: str) -> dict[str, Any]:
        try:
            symbol = normalize_ticker(ticker)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return engine.list_filings(symbol)

    @app.post("/v1/stocks/{ticker}/filings/discover")
    async def discover_stock_filings(
        ticker: str, body: FilingDiscoverRequest | None = None
    ) -> dict[str, Any]:
        try:
            symbol = normalize_ticker(ticker)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return await engine.discover_and_analyze_filings(symbol, body or FilingDiscoverRequest())

    @app.post("/v1/stocks/news/analyze")
    async def analyze_stock_news(body: NewsAnalyzeRequest) -> dict[str, Any]:
        return await engine.analyze_news_item(body)

    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="StockNews Agent Standalone Server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8081)
    args = parser.parse_args()
    uvicorn.run(create_standalone_app(), host=args.host, port=args.port)


if __name__ == "__main__":
    main()
