"""Alert delivery with idempotency, per-cluster cooldown and per-topic hourly rate limit."""

from collections.abc import Callable
from datetime import datetime
from html import escape
from typing import Any

import structlog
from newsagent.common.db import repository as repo
from newsagent.common.notify import Notifier
from newsagent.common.settings import utcnow
from newsagent.contracts.config import TopicsConfig
from newsagent.contracts.events import AlertCandidate
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine

log = structlog.get_logger()

SINK = "alert"
COOLDOWN_S = 21600
RATE_WINDOW_S = 3600


def _always(_topic_id: str) -> bool:
    return True


class AlertSink:
    def __init__(
        self,
        engine: AsyncEngine,
        redis: Redis,
        config_provider: Callable[[], TopicsConfig],
        notifier: Notifier,
        clock: Callable[[], datetime] = utcnow,
        *,
        alerts_enabled: Callable[[str], bool] = _always,
    ) -> None:
        self._engine = engine
        self._redis = redis
        self._config = config_provider  # live registry snapshot
        self._alerts_enabled = alerts_enabled
        self._notifier = notifier
        self._clock = clock

    async def handle(self, payload: dict[str, Any]) -> None:
        a = AlertCandidate.model_validate(payload)
        async with self._engine.connect() as conn:
            if await repo.was_delivered(conn, SINK, a.article_id, a.tenant):
                log.info("alert_already_delivered", article_id=a.article_id)
                return

        # Resolve config first: an unknown topic/tenant must not consume cooldown or rate budget.
        config = self._config()
        try:
            topic = config.topic(a.topic_id)
            channels = config.tenant(a.tenant).alert_channels
        except KeyError as exc:
            log.error(
                "alert_unknown_topic_or_tenant",
                article_id=a.article_id,
                topic_id=a.topic_id,
                tenant=a.tenant,
                missing=str(exc),
            )
            return

        if not self._alerts_enabled(a.topic_id):
            log.info("alerts_disabled_for_topic", article_id=a.article_id, topic_id=a.topic_id)
            return

        cooldown_key = f"alert_cl:{a.topic_id}:{a.cluster_id}"
        if not await self._redis.set(cooldown_key, 1, nx=True, ex=COOLDOWN_S):
            log.info("alert_cluster_cooldown", article_id=a.article_id, cluster_id=a.cluster_id)
            return

        rate_key = f"alerts:{a.topic_id}:{self._clock().strftime('%Y%m%d%H')}"
        async with self._redis.pipeline(transaction=True) as pipe:
            pipe.incr(rate_key)
            pipe.expire(rate_key, RATE_WINDOW_S)
            count, _ = await pipe.execute()
        if count > topic.alerts_per_hour:
            log.warning(
                "alert_rate_limited",
                article_id=a.article_id,
                topic_id=a.topic_id,
                limit=topic.alerts_per_hour,
            )
            # Nothing was sent: do not suppress the cluster for the whole cooldown.
            await self._redis.delete(cooldown_key)
            return

        text = f"[{a.topic_id}] {a.title}\nrelevance {a.relevance:.2f}\n{a.url}"
        subject = f"Alert {a.topic_id}: {a.title[:80]}"
        html = (
            f"<p><b>[{escape(a.topic_id)}]</b> {escape(a.title)}</p>"
            f'<p>relevance {a.relevance:.2f}<br><a href="{escape(a.url)}">{escape(a.url)}</a></p>'
        )
        try:
            for channel in channels:
                await self._send_channel(channel, a, subject, text, html)
        except Exception:
            # Give back the budget and let the redelivered message pass the cooldown again.
            await self._redis.decr(rate_key)
            await self._redis.delete(cooldown_key)
            raise

        async with self._engine.begin() as conn:
            await repo.record_delivery(
                conn, SINK, a.article_id, a.tenant, "sent", {"channels": channels}
            )
        log.info("alert_sent", article_id=a.article_id, topic_id=a.topic_id, channels=channels)

    async def _send_channel(
        self, channel: str, a: AlertCandidate, subject: str, text: str, html: str
    ) -> None:
        """Send on one channel at most once per (article, tenant), even across redeliveries."""
        sink = f"{SINK}:{channel}"
        async with self._engine.connect() as conn:
            if await repo.was_delivered(conn, sink, a.article_id, a.tenant):
                return
        await self._notifier.send(channel, subject, text, html)
        async with self._engine.begin() as conn:
            await repo.record_delivery(conn, sink, a.article_id, a.tenant, "sent", {})
