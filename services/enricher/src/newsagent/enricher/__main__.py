"""Entry point: `python -m newsagent.enricher`."""

import asyncio
import contextlib
import socket

import structlog
from newsagent.common.budget import LlmBudget
from newsagent.common.db.engine import create_engine
from newsagent.common.health import start_health_server
from newsagent.common.logging import configure_logging
from newsagent.common.netguard import make_http_client
from newsagent.common.registry import registry_from_settings
from newsagent.common.settings import get_settings
from newsagent.common.worker import install_signal_handlers, run_consumer
from newsagent.contracts.bus import RedisStreamsBus
from newsagent.contracts.streams import RAW
from newsagent.enricher.cluster import ClusterIndex
from newsagent.enricher.llm import LlmEnricher
from newsagent.enricher.service import EnricherService
from redis.asyncio import Redis
from sqlalchemy import text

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
    settings.require_no_llm_mock_in_prod()  # test/e2e switch, never in prod
    configure_logging("enricher")
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    bus = RedisStreamsBus(redis)
    engine = create_engine(settings.database_url)
    registry = registry_from_settings(engine, redis, settings)
    http = make_http_client(settings)
    budget = LlmBudget(redis, settings.llm_daily_budget_usd)
    llm = LlmEnricher(
        settings.llm_model,
        settings.llm_fallback_model,
        settings.prompts_dir / "enrich_v2.md",
        budget,
        settings.llm_mock_response,
        settings.llm_api_base,
    )
    service = EnricherService(
        bus,
        redis,
        registry.current,
        http,
        ClusterIndex(redis),
        llm,
        budget,
        owner_of=registry.owner_of,
        user_budget_usd=registry.llm_budget_usd,
    )
    stop = asyncio.Event()
    install_signal_handlers(stop)
    await bus.ensure_group(RAW, GROUP)

    async def pg_ready() -> bool:
        async with engine.connect() as c:
            await c.execute(text("SELECT 1"))
        return True

    health = await start_health_server(
        settings.health_port, {"redis": redis.ping, "postgres": pg_ready}
    )
    reenrich = asyncio.create_task(_reenrich_loop(service, stop))
    try:
        await registry.start()  # inside try: a failed start still cleans up
        await run_consumer(bus, RAW, GROUP, socket.gethostname(), service.handle_raw, stop=stop)
    finally:
        stop.set()
        reenrich.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await reenrich
        await health.cleanup()
        await registry.stop()
        await http.aclose()
        await engine.dispose()
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
