"""Entry point: `python -m newsagent.scheduler`."""

import asyncio
import os
import signal
import socket

from newsagent.common.health import start_health_server
from newsagent.common.logging import configure_logging
from newsagent.common.settings import get_settings
from newsagent.common.worker import install_signal_handlers
from newsagent.contracts.bus import RedisStreamsBus
from newsagent.plugins.registry import known_provider_names
from newsagent.scheduler.service import LeaderLock, Scheduler
from redis.asyncio import Redis


async def main() -> None:
    settings = get_settings()
    configure_logging("scheduler")
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    bus = RedisStreamsBus(redis)
    instance_id = f"{socket.gethostname()}:{os.getpid()}"
    lock = LeaderLock(redis, instance_id=instance_id)
    scheduler = Scheduler(bus, lock, settings.topics_path, known_provider_names())
    stop = asyncio.Event()
    install_signal_handlers(stop)
    asyncio.get_running_loop().add_signal_handler(signal.SIGHUP, scheduler.reload)
    health = await start_health_server(settings.health_port, {"redis": redis.ping})
    await scheduler.start()
    renew = asyncio.create_task(scheduler.renew_loop(stop))
    try:
        await stop.wait()
    finally:
        await renew
        await scheduler.shutdown()
        await lock.release()
        await health.cleanup()
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
