"""Entry point: `python -m newsagent.api`."""

import asyncio

import uvicorn
from newsagent.api.app import check_startup, create_app
from newsagent.common.db.engine import create_engine
from newsagent.common.logging import configure_logging
from newsagent.common.registry import registry_from_settings
from newsagent.common.settings import get_settings
from newsagent.contracts.bus import RedisStreamsBus
from redis.asyncio import Redis


async def main() -> None:
    settings = get_settings()
    configure_logging("api")
    engine = create_engine(settings.database_url)
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    bus = RedisStreamsBus(redis)
    registry = registry_from_settings(engine, redis, settings)
    try:
        await check_startup(settings, engine)  # prod start rules (spec 7.1)
        await registry.start()
        app = create_app(settings, engine, bus, redis, registry.current)
        server = uvicorn.Server(
            uvicorn.Config(app, host="0.0.0.0", port=settings.health_port, log_config=None)
        )
        await server.serve()
    finally:
        await registry.stop()
        await engine.dispose()
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
