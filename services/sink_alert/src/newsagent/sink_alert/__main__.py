"""Entry point: `python -m newsagent.sink_alert`."""

import asyncio
import socket

from newsagent.common.db.engine import create_engine
from newsagent.common.health import start_health_server
from newsagent.common.logging import configure_logging
from newsagent.common.netguard import make_http_client
from newsagent.common.notify import EmailNotifier, MultiNotifier, TelegramNotifier
from newsagent.common.settings import get_settings
from newsagent.common.worker import install_signal_handlers, run_consumer
from newsagent.contracts.bus import RedisStreamsBus
from newsagent.contracts.config import load_topics
from newsagent.contracts.streams import ALERTS
from newsagent.plugins.registry import known_provider_names
from newsagent.sink_alert.service import AlertSink
from redis.asyncio import Redis
from sqlalchemy import text

GROUP = "sink_alert"


async def main() -> None:
    settings = get_settings()
    configure_logging("sink_alert")
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    bus = RedisStreamsBus(redis)
    engine = create_engine(settings.database_url)
    config = load_topics(settings.topics_path, known_provider_names())
    http = make_http_client(settings)
    notifier = MultiNotifier(
        {
            "telegram": TelegramNotifier(
                http, settings.telegram_bot_token, settings.telegram_chats
            ),
            "email": EmailNotifier(
                settings.smtp_host,
                settings.smtp_port,
                settings.smtp_user,
                settings.smtp_password,
                settings.smtp_from,
                settings.email_recipients,
            ),
        }
    )
    sink = AlertSink(engine, redis, config, notifier)
    stop = asyncio.Event()
    install_signal_handlers(stop)
    await bus.ensure_group(ALERTS, GROUP)

    async def pg_ready() -> bool:
        async with engine.connect() as c:
            await c.execute(text("SELECT 1"))
        return True

    health = await start_health_server(
        settings.health_port, {"redis": redis.ping, "postgres": pg_ready}
    )
    try:
        await run_consumer(bus, ALERTS, GROUP, socket.gethostname(), sink.handle, stop=stop)
    finally:
        await health.cleanup()
        await http.aclose()
        await engine.dispose()
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
