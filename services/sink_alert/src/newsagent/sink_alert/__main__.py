"""Entry point: `python -m newsagent.sink_alert`."""

import asyncio
import socket

from newsagent.common.db.engine import create_engine
from newsagent.common.health import start_health_server
from newsagent.common.logging import configure_logging
from newsagent.common.netguard import make_http_client
from newsagent.common.notify import EmailNotifier, MultiNotifier, TelegramNotifier
from newsagent.common.registry import registry_from_settings
from newsagent.common.settings import get_settings
from newsagent.common.worker import install_signal_handlers, run_consumer
from newsagent.contracts.bus import RedisStreamsBus
from newsagent.contracts.streams import ALERTS, OPS
from newsagent.sink_alert.service import AlertSink, OpsSink
from redis.asyncio import Redis
from sqlalchemy import text

GROUP = "sink_alert"
OPS_GROUP = "sink_alert_ops"


async def main() -> None:
    settings = get_settings()
    configure_logging("sink_alert")
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    bus = RedisStreamsBus(redis)
    engine = create_engine(settings.database_url)
    registry = registry_from_settings(engine, redis, settings)
    http = make_http_client(settings)
    notifier = MultiNotifier(
        {
            "telegram": TelegramNotifier(
                http, settings.telegram_bot_token, registry.addresses("telegram")
            ),
            "email": EmailNotifier(
                settings.smtp_host,
                settings.smtp_port,
                settings.smtp_user,
                settings.smtp_password,
                settings.smtp_from,
                registry.addresses("email"),
            ),
        }
    )
    # Address books are live views (static settings + verified DB channels) and the topic
    # config is read per alert, so registry refreshes apply without a restart.
    sink = AlertSink(
        engine, redis, registry.current, notifier, alerts_enabled=registry.alerts_enabled
    )
    ops_sink = OpsSink(engine, redis, notifier, registry.addresses)
    stop = asyncio.Event()
    install_signal_handlers(stop)
    await bus.ensure_group(ALERTS, GROUP)
    await bus.ensure_group(OPS, OPS_GROUP)

    async def pg_ready() -> bool:
        async with engine.connect() as c:
            await c.execute(text("SELECT 1"))
        return True

    health = await start_health_server(
        settings.health_port, {"redis": redis.ping, "postgres": pg_ready}
    )
    try:
        await registry.start()  # inside try: a failed start still cleans up
        consumer = socket.gethostname()
        tasks = [
            asyncio.create_task(
                run_consumer(bus, ALERTS, GROUP, consumer, sink.handle, stop=stop), name="alerts"
            ),
            asyncio.create_task(
                run_consumer(bus, OPS, OPS_GROUP, consumer, ops_sink.handle, stop=stop),
                name="ops",
            ),
        ]
        try:
            # If either consumer dies, stop the other one cleanly and surface the error.
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            stop.set()
            await asyncio.gather(*tasks)
        finally:
            stop.set()
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        await health.cleanup()
        await registry.stop()
        await http.aclose()
        await engine.dispose()
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
