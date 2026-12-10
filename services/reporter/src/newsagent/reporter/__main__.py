"""Entry point: `python -m newsagent.reporter [--once --topic ID]`.

Without arguments it consumes `news.report_requests` (group `reporter`). With `--once` it
handles one ReportRequest for the topic with `scheduled_at=now`, then exits.
"""

import argparse
import asyncio
import socket
import sys

import structlog
from newsagent.common.budget import LlmBudget
from newsagent.common.db.engine import create_engine
from newsagent.common.health import start_health_server
from newsagent.common.logging import configure_logging
from newsagent.common.netguard import make_http_client
from newsagent.common.notify import EmailNotifier, MultiNotifier, TelegramNotifier
from newsagent.common.registry import registry_from_settings
from newsagent.common.settings import get_settings, utcnow
from newsagent.common.worker import install_signal_handlers, run_consumer
from newsagent.contracts.bus import RedisStreamsBus
from newsagent.contracts.events import ReportRequest
from newsagent.contracts.streams import REPORT_REQUESTS
from newsagent.enricher.llm import LlmEnricher
from newsagent.reporter.service import PROMPT_NAME, Reporter
from redis.asyncio import Redis
from sqlalchemy import text

GROUP = "reporter"

log = structlog.get_logger()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="newsagent.reporter")
    p.add_argument("--once", action="store_true", help="report one topic now, then exit")
    p.add_argument("--topic", help="topic id (required with --once)")
    args = p.parse_args(argv)
    if args.once and not args.topic:
        p.error("--once requires --topic")
    return args


async def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    settings = get_settings()
    settings.require_no_llm_mock_in_prod()  # test/e2e switch, never in prod
    configure_logging("reporter")
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    bus = RedisStreamsBus(redis)
    engine = create_engine(settings.database_url)
    registry = registry_from_settings(engine, redis, settings)
    http = make_http_client(settings)
    try:
        budget = LlmBudget(redis, settings.llm_daily_budget_usd)
        llm = LlmEnricher(
            settings.llm_model,
            settings.llm_fallback_model,
            settings.prompts_dir / PROMPT_NAME,
            budget,
            mock_response=settings.llm_mock_response,
            api_base=settings.llm_api_base,
        )
        # Live address books: owner channels verified after start are picked up on refresh.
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
        # Raises when ENV=prod and FEEDBACK_SECRET is empty: the reporter does not start.
        reporter = Reporter(engine, registry, llm, budget, notifier, settings, redis=redis)

        if args.once:
            try:
                await registry.refresh()
                req = ReportRequest(topic_id=args.topic, scheduled_at=utcnow())
                await reporter.handle(req.model_dump(mode="json"))
            except Exception:
                log.exception("report_once_failed", topic_id=args.topic)
                return 1
            return 0

        stop = asyncio.Event()
        install_signal_handlers(stop)
        await bus.ensure_group(REPORT_REQUESTS, GROUP)

        async def pg_ready() -> bool:
            async with engine.connect() as c:
                await c.execute(text("SELECT 1"))
            return True

        health = await start_health_server(
            settings.health_port, {"redis": redis.ping, "postgres": pg_ready}
        )
        try:
            await registry.start()  # inside try: a failed start still cleans up
            await run_consumer(
                bus, REPORT_REQUESTS, GROUP, socket.gethostname(), reporter.handle, stop=stop
            )
        finally:
            await health.cleanup()
            await registry.stop()
        return 0
    finally:
        await http.aclose()
        await engine.dispose()
        await redis.aclose()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
