"""Entry point: `python -m newsagent.store`."""

import asyncio
import socket

from newsagent.common.db.engine import create_engine
from newsagent.common.health import start_health_server
from newsagent.common.logging import configure_logging
from newsagent.common.settings import get_settings
from newsagent.common.worker import install_signal_handlers, run_consumer
from newsagent.contracts.bus import RedisStreamsBus
from newsagent.contracts.streams import ENRICHED, LINKS
from newsagent.store.service import StoreService
from redis.asyncio import Redis
from sqlalchemy import text

GROUP = "store"


async def main() -> None:
    settings = get_settings()
    configure_logging("store")
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    bus = RedisStreamsBus(redis)
    engine = create_engine(settings.database_url)
    service = StoreService(engine)
    stop = asyncio.Event()
    install_signal_handlers(stop)
    await bus.ensure_group(ENRICHED, GROUP)
    await bus.ensure_group(LINKS, GROUP)

    async def pg_ready() -> bool:
        async with engine.connect() as c:
            await c.execute(text("SELECT 1"))
        return True

    health = await start_health_server(
        settings.health_port, {"redis": redis.ping, "postgres": pg_ready}
    )
    consumer = socket.gethostname()
    try:
        await asyncio.gather(
            run_consumer(bus, ENRICHED, GROUP, consumer, service.handle_enriched, stop=stop),
            run_consumer(bus, LINKS, GROUP, consumer, service.handle_link, stop=stop),
        )
    finally:
        stop.set()
        await health.cleanup()
        await engine.dispose()
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
