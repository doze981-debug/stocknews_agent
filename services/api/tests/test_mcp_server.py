import httpx
import pytest
from newsagent.mcp.server import NewsagentClient, _source_summary, mcp


def test_source_summary_hides_configuration() -> None:
    assert _source_summary({"id": "feed", "config": {"url": "https://token@example.test/rss"}}) == {
        "id": "feed"
    }


def test_client_rejects_remote_endpoints_by_default(monkeypatch) -> None:
    monkeypatch.delenv("NEWSAGENT_MCP_ALLOW_REMOTE", raising=False)
    with pytest.raises(ValueError, match="localhost"):
        NewsagentClient("https://example.test")


@pytest.mark.asyncio
async def test_declares_the_supported_tools() -> None:
    assert {tool.name for tool in await mcp.list_tools()} == {
        "create_topic",
        "get_topic",
        "list_articles",
        "list_sources",
        "list_topics",
        "scraper_status",
        "stock_discuss",
        "stock_filings_discover",
        "stock_filings_list",
        "stock_filings_search",
        "stock_fundamentals",
        "stock_news_analyze",
        "stock_report",
        "stock_search",
    }


@pytest.mark.asyncio
async def test_client_sends_server_credential_without_returning_it() -> None:
    seen: dict[str, str] = {}

    async def handler(request: httpx.Request) -> httpx.Response:
        seen["api_key"] = request.headers["x-api-key"]
        return httpx.Response(200, json={"status": "ok"})

    client = NewsagentClient(
        "http://127.0.0.1:8080",
        "server-only-secret",
        transport=httpx.MockTransport(handler),
    )

    assert await client.request("GET", "/health") == {"status": "ok"}
    assert seen == {"api_key": "server-only-secret"}


@pytest.mark.asyncio
async def test_client_redacts_error_details() -> None:
    client = NewsagentClient(
        "http://127.0.0.1:8080",
        transport=httpx.MockTransport(lambda request: httpx.Response(401, text="secret details")),
    )

    with pytest.raises(RuntimeError, match=r"failed \(401\)"):
        await client.request("GET", "/v1/topics")
