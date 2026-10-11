"""Entry point: `python -m newsagent.api`."""

import asyncio

import uvicorn
from newsagent.api.app import create_app
from newsagent.common.db.engine import create_engine
from newsagent.common.logging import configure_logging
from newsagent.common.settings import get_settings
from newsagent.contracts.bus import RedisStreamsBus
from newsagent.contracts.config import load_topics
from redis.asyncio import Redis


async def main() -> None:
    settings = get_settings()
    configure_logging("api")
    engine = create_engine(settings.database_url)
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    bus = RedisStreamsBus(redis)
    app = create_app(settings, engine, bus, redis, lambda: load_topics(settings.topics_path))
    server = uvicorn.Server(
        uvicorn.Config(app, host="0.0.0.0", port=settings.health_port, log_config=None)
    )
    try:
        await server.serve()
    finally:
        await engine.dispose()
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
