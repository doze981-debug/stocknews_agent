"""Entry point: `python -m newsagent.profiler`."""

import asyncio
import contextlib
import socket

import structlog
from newsagent.common.db.engine import create_engine
from newsagent.common.health import start_health_server
from newsagent.common.logging import configure_logging
from newsagent.common.netguard import make_http_client
from newsagent.common.settings import get_settings
from newsagent.common.worker import install_signal_handlers, run_consumer
from newsagent.contracts.bus import RedisStreamsBus
from newsagent.contracts.streams import PROFILE_REQUESTS
from newsagent.plugins.registry import build_providers
from newsagent.profiler.llm import make_llm_call
from newsagent.profiler.service import Profiler
from redis.asyncio import Redis
from sqlalchemy import text

GROUP = "profiler"
RETRY_DRAIN_EVERY_S = 60

log = structlog.get_logger()


async def _retry_loop(profiler: Profiler, stop: asyncio.Event) -> None:
    """Every 60 s republish the delayed (fallback) regenerate requests that are due."""
    while not stop.is_set():
        try:
            n = await profiler.drain_retries()
            if n:
                log.info("profile_retries_published", count=n)
        except Exception:
            log.exception("profile_retry_drain_failed")
        try:
            await asyncio.wait_for(stop.wait(), timeout=RETRY_DRAIN_EVERY_S)
        except TimeoutError:
            pass


async def main() -> None:
    settings = get_settings()
    settings.require_no_llm_mock_in_prod()  # test/e2e switch, never in prod
    configure_logging("profiler")
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    bus = RedisStreamsBus(redis)
    engine = create_engine(settings.database_url)
    http = make_http_client(settings)
    providers = build_providers(redis)  # same wiring as the ingestor (needs_redis)
    llm_call = make_llm_call(
        settings.llm_model,
        settings.llm_fallback_model,
        settings.llm_mock_response,
        unpriced_cost_usd=settings.llm_est_cost_per_call_usd,
        api_base=settings.llm_api_base,
    )
    profiler = Profiler(engine, bus, redis, http, llm_call, providers, settings=settings)
    stop = asyncio.Event()
    install_signal_handlers(stop)
    await bus.ensure_group(PROFILE_REQUESTS, GROUP)

    async def pg_ready() -> bool:
        async with engine.connect() as c:
            await c.execute(text("SELECT 1"))
        return True

    health = await start_health_server(
        settings.health_port, {"redis": redis.ping, "postgres": pg_ready}
    )
    retries = asyncio.create_task(_retry_loop(profiler, stop))
    try:
        await run_consumer(
            bus, PROFILE_REQUESTS, GROUP, socket.gethostname(), profiler.handle, stop=stop
        )
    finally:
        stop.set()
        retries.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await retries
        await health.cleanup()
        await http.aclose()
        await engine.dispose()
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
