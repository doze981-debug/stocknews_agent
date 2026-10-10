"""Entry point: `python -m newsagent.ingestor`."""

import asyncio
import socket

import httpx
from newsagent.common.health import start_health_server
from newsagent.common.logging import configure_logging
from newsagent.common.settings import get_settings
from newsagent.common.worker import install_signal_handlers, run_consumer
from newsagent.contracts.bus import RedisStreamsBus
from newsagent.contracts.config import load_topics
from newsagent.contracts.streams import JOBS
from newsagent.ingestor.service import Ingestor
from newsagent.plugins.registry import known_provider_names, load_providers
from redis.asyncio import Redis

GROUP = "ingestor"


async def main() -> None:
    settings = get_settings()
    configure_logging("ingestor")
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    bus = RedisStreamsBus(redis)
    config = load_topics(settings.topics_path, known_provider_names())
    providers = {name: cls() for name, cls in load_providers().items()}
    http = httpx.AsyncClient(
        timeout=settings.http_timeout_s,
        follow_redirects=True,
        headers={"User-Agent": "newsagent/0.1"},
    )
    ingestor = Ingestor(bus, redis, config, providers, http)
    stop = asyncio.Event()
    install_signal_handlers(stop)
    await bus.ensure_group(JOBS, GROUP)
    health = await start_health_server(settings.health_port, {"redis": redis.ping})
    try:
        await run_consumer(bus, JOBS, GROUP, socket.gethostname(), ingestor.handle_job, stop=stop)
    finally:
        await health.cleanup()
        await http.aclose()
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
