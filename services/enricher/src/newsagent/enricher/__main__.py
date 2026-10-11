"""Entry point: `python -m newsagent.enricher`."""

import asyncio
import contextlib
import socket

import httpx
import structlog
from newsagent.common.budget import LlmBudget
from newsagent.common.health import start_health_server
from newsagent.common.logging import configure_logging
from newsagent.common.settings import get_settings
from newsagent.common.worker import install_signal_handlers, run_consumer
from newsagent.contracts.bus import RedisStreamsBus
from newsagent.contracts.config import load_topics
from newsagent.contracts.streams import RAW
from newsagent.enricher.cluster import ClusterIndex
from newsagent.enricher.llm import LlmEnricher
from newsagent.enricher.service import EnricherService
from newsagent.plugins.registry import known_provider_names
from redis.asyncio import Redis

GROUP = "enricher"
REENRICH_EVERY_S = 600

log = structlog.get_logger()


async def _reenrich_loop(service: EnricherService, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=REENRICH_EVERY_S)
        except TimeoutError:
            pass
        if stop.is_set():
            break
        try:
            n = await service.process_reenrich()
            if n:
                log.info("reenrich_done", count=n)
        except Exception:
            log.exception("reenrich_failed")


async def main() -> None:
    settings = get_settings()
    configure_logging("enricher")
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    bus = RedisStreamsBus(redis)
    config = load_topics(settings.topics_path, known_provider_names())
    http = httpx.AsyncClient(
        timeout=settings.http_timeout_s,
        follow_redirects=True,
        headers={"User-Agent": "newsagent/0.1"},
    )
    budget = LlmBudget(redis, settings.llm_daily_budget_usd)
    llm = LlmEnricher(
        settings.llm_model,
        settings.llm_fallback_model,
        settings.prompts_dir / "enrich_v1.md",
        budget,
        settings.llm_mock_response,
    )
    service = EnricherService(bus, redis, config, http, ClusterIndex(redis), llm, budget)
    stop = asyncio.Event()
    install_signal_handlers(stop)
    await bus.ensure_group(RAW, GROUP)
    health = await start_health_server(settings.health_port, {"redis": redis.ping})
    reenrich = asyncio.create_task(_reenrich_loop(service, stop))
    try:
        await run_consumer(bus, RAW, GROUP, socket.gethostname(), service.handle_raw, stop=stop)
    finally:
        stop.set()
        reenrich.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await reenrich
        await health.cleanup()
        await http.aclose()
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
