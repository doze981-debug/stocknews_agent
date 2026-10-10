import json
import socket
import sys

import aiohttp
import pytest
import structlog
from newsagent.common import healthcheck
from newsagent.common.health import start_health_server
from newsagent.common.logging import bind_context, clear_context, configure_logging
from newsagent.common.metrics import ARTICLES_FETCHED, ENRICH_LATENCY_S


@pytest.fixture
def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def _get(port, path):
    async with aiohttp.ClientSession() as c, c.get(f"http://127.0.0.1:{port}{path}") as r:
        return r.status, await r.text()


async def test_health_ok(free_port):
    runner = await start_health_server(free_port, {})
    try:
        status, body = await _get(free_port, "/health")
        assert status == 200 and json.loads(body) == {"status": "ok"}
        status, _ = await _get(free_port, "/ready")
        assert status == 200
    finally:
        await runner.cleanup()


async def test_ready_503_when_check_false(free_port):
    async def good():
        return True

    async def bad():
        return False

    async def boom():
        raise RuntimeError("x")

    runner = await start_health_server(free_port, {"redis": good, "db": bad, "q": boom})
    try:
        status, body = await _get(free_port, "/ready")
        assert status == 503
        d = json.loads(body)
        assert d["checks"] == {"redis": True, "db": False, "q": False}
        assert "db" in body
    finally:
        await runner.cleanup()


async def test_metrics_exposes_counters(free_port):
    ARTICLES_FETCHED.labels(provider="rss").inc()
    ENRICH_LATENCY_S.observe(3)
    runner = await start_health_server(free_port, {})
    try:
        status, body = await _get(free_port, "/metrics")
        assert status == 200
        assert "articles_fetched_total" in body
        assert 'provider="rss"' in body
        assert 'enrich_latency_s_bucket{le="1800.0"}' in body
    finally:
        await runner.cleanup()


async def test_healthcheck_cli(free_port, monkeypatch):
    import asyncio

    runner = await start_health_server(free_port, {})
    try:
        monkeypatch.setenv("HEALTH_PORT", str(free_port))
        assert await asyncio.to_thread(healthcheck.main) == 0
    finally:
        await runner.cleanup()
    assert await asyncio.to_thread(healthcheck.main) == 1


def test_logging_json(capsys):
    configure_logging("svc-a")
    bind_context(article_id="a1")
    structlog.get_logger().info("hello", k=1)
    clear_context()
    structlog.get_logger().info("after")
    lines = [json.loads(x) for x in capsys.readouterr().out.strip().splitlines()]
    assert lines[0]["service"] == "svc-a" and lines[0]["article_id"] == "a1"
    assert lines[0]["event"] == "hello" and lines[0]["k"] == 1
    assert lines[0]["timestamp"].endswith("Z")
    assert lines[1]["service"] == "svc-a" and "article_id" not in lines[1]
    assert sys.stdout is not None
