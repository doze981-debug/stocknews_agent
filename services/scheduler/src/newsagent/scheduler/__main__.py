"""Entry point: `python -m newsagent.scheduler`."""

import asyncio
import os
import socket

from newsagent.common.db.engine import create_engine
from newsagent.common.health import start_health_server
from newsagent.common.logging import configure_logging
from newsagent.common.settings import get_settings
from newsagent.common.worker import install_signal_handlers
from newsagent.contracts.bus import RedisStreamsBus
from newsagent.scheduler.service import DbScheduler, LeaderLock
from redis.asyncio import Redis
from sqlalchemy import text


async def main() -> None:
    settings = get_settings()
    configure_logging("scheduler")
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    engine = create_engine(settings.database_url)
    bus = RedisStreamsBus(redis)
    instance_id = f"{socket.gethostname()}:{os.getpid()}"
    lock = LeaderLock(redis, instance_id=instance_id)
    scheduler = DbScheduler(engine, bus, lock)
    stop = asyncio.Event()
    install_signal_handlers(stop)

    async def db_ping() -> bool:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        return True

    health = await start_health_server(settings.health_port, {"redis": redis.ping, "db": db_ping})
    await scheduler.renew_leadership()  # first tick must not wait for the renew loop
    renew = asyncio.create_task(scheduler.renew_loop(stop))
    try:
        await scheduler.run(stop)
    finally:
        stop.set()
        await renew
        await lock.release()
        await health.cleanup()
        await engine.dispose()
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
