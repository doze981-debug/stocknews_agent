"""Entry point: `python -m newsagent.sink_digest [--once --tenant X]`."""

import argparse
import asyncio
import sys

import structlog
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from newsagent.common.budget import LlmBudget
from newsagent.common.db.engine import create_engine
from newsagent.common.health import start_health_server
from newsagent.common.logging import configure_logging
from newsagent.common.netguard import make_http_client
from newsagent.common.notify import EmailNotifier, MultiNotifier, TelegramNotifier
from newsagent.common.settings import get_settings
from newsagent.common.worker import install_signal_handlers
from newsagent.contracts.config import load_topics
from newsagent.enricher.llm import LlmEnricher
from newsagent.plugins.registry import known_provider_names
from newsagent.sink_digest.service import PROMPT_NAME, DigestBuilder
from redis.asyncio import Redis
from sqlalchemy import text

log = structlog.get_logger()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="newsagent.sink_digest")
    p.add_argument("--once", action="store_true", help="build and send one digest, then exit")
    p.add_argument("--tenant", help="tenant id (required with --once)")
    args = p.parse_args(argv)
    if args.once and not args.tenant:
        p.error("--once requires --tenant")
    return args


async def _job(builder: DigestBuilder, tenant_id: str) -> None:
    try:
        await builder.run_and_send(tenant_id)
    except Exception:
        log.exception("digest_job_failed", tenant=tenant_id)


async def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    settings = get_settings()
    configure_logging("sink_digest")
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    engine = create_engine(settings.database_url)
    http = make_http_client(settings)
    config = load_topics(settings.topics_path, known_provider_names())
    budget = LlmBudget(redis, settings.llm_daily_budget_usd)
    llm = LlmEnricher(
        settings.llm_model,
        settings.llm_fallback_model,
        settings.prompts_dir / PROMPT_NAME,
        budget,
        mock_response=settings.llm_mock_response,
    )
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
    builder = DigestBuilder(
        engine,
        config,
        llm,
        budget,
        notifier,
        settings.digest_output_dir,
        prompts_dir=settings.prompts_dir,
        lag_minutes=settings.digest_lag_minutes,
    )
    try:
        if args.once:
            try:
                config.tenant(args.tenant)
                await builder.run_and_send(args.tenant)
            except Exception:
                log.exception("digest_once_failed", tenant=args.tenant)
                return 1
            return 0

        scheduler = AsyncIOScheduler()
        for tenant in config.tenants:
            if tenant.digest is None:
                continue
            scheduler.add_job(
                _job,
                CronTrigger.from_crontab(tenant.digest.cron, timezone=tenant.digest.tz),
                args=[builder, tenant.id],
                id=f"digest:{tenant.id}",
                max_instances=1,
                coalesce=True,
            )
        stop = asyncio.Event()
        install_signal_handlers(stop)

        async def pg_ready() -> bool:
            async with engine.connect() as c:
                await c.execute(text("SELECT 1"))
            return True

        health = await start_health_server(
            settings.health_port, {"redis": redis.ping, "postgres": pg_ready}
        )
        scheduler.start()
        try:
            await stop.wait()
        finally:
            scheduler.shutdown(wait=False)
            await health.cleanup()
        return 0
    finally:
        await http.aclose()
        await engine.dispose()
        await redis.aclose()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
