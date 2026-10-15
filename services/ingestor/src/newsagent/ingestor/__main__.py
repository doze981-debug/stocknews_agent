"""Entry point: `python -m newsagent.ingestor`."""

import asyncio
import inspect
import socket

from newsagent.common.db.engine import create_engine
from newsagent.common.health import start_health_server
from newsagent.common.logging import configure_logging
from newsagent.common.netguard import make_http_client
from newsagent.common.registry import registry_from_settings
from newsagent.common.settings import get_settings
from newsagent.common.worker import install_signal_handlers, run_consumer
from newsagent.contracts.bus import RedisStreamsBus
from newsagent.contracts.streams import JOBS
from newsagent.ingestor.service import Ingestor
from newsagent.plugins.registry import load_providers
from redis.asyncio import Redis
from sqlalchemy import text

GROUP = "ingestor"


def build_provider(cls, redis: Redis):
    """Instantiate a provider; those that crawl politely (sitemap, scrape) declare a ``redis``
    constructor parameter and get the process-wide Redis for robots.txt caching and the
    per-domain rate limit (PoliteFetcher). The HTTP client is still passed per fetch."""
    if "redis" in inspect.signature(cls).parameters:
        return cls(redis=redis)
    return cls()


async def main() -> None:
    settings = get_settings()
    configure_logging("ingestor")
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    bus = RedisStreamsBus(redis)
    engine = create_engine(settings.database_url)
    registry = registry_from_settings(engine, redis, settings)
    # One instance per provider for the whole process: per-instance rate gates (e.g. the
    # scholar provider's arXiv gate) only work if the instance is reused across jobs.
    providers = {name: build_provider(cls, redis) for name, cls in load_providers().items()}
    http = make_http_client(settings)
    catalog_http = make_http_client(settings, allow_internal=True)
    ingestor = Ingestor(
        bus,
        redis,
        registry.current,
        providers,
        http,
        engine,
        profile_version=registry.profile_version,
        catalog_http=catalog_http,
    )
    stop = asyncio.Event()
    install_signal_handlers(stop)
    await bus.ensure_group(JOBS, GROUP)

    async def pg_ready() -> bool:
        async with engine.connect() as c:
            await c.execute(text("SELECT 1"))
        return True

    health = await start_health_server(
        settings.health_port, {"redis": redis.ping, "postgres": pg_ready}
    )
    try:
        await registry.start()  # inside try: a failed start still cleans up
        await run_consumer(bus, JOBS, GROUP, socket.gethostname(), ingestor.handle_job, stop=stop)
    finally:
        await health.cleanup()
        await registry.stop()
        await http.aclose()
        await catalog_http.aclose()
        await engine.dispose()
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
