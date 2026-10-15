"""Alert delivery with idempotency, per-cluster cooldown and per-topic hourly rate limit."""

from collections.abc import Callable, Mapping
from datetime import datetime
from html import escape
from typing import Any

import structlog
from newsagent.common.db import repository as repo
from newsagent.common.db import topics_repo
from newsagent.common.metrics import OPS_NOTIFICATIONS
from newsagent.common.notify import Notifier
from newsagent.common.registry import channel_name
from newsagent.common.settings import utcnow
from newsagent.contracts.config import TopicsConfig
from newsagent.contracts.events import AlertCandidate, SourceHealthEvent
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine

log = structlog.get_logger()

SINK = "alert"
COOLDOWN_S = 21600
RATE_WINDOW_S = 3600
OPS_DEDUP_TTL_S = 21600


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


class OpsSink:
    """Delivers source health events (`news.ops`) to the verified channels of admin users.

    Accepted tradeoffs (at-most-once-ish, by design): a hard kill between the dedup SET NX and
    the send loses that notification for the 6 h dedup window; a partial channel failure counts
    as success (only a total failure is retried); and a crash between the DB commit and the
    publish in the ingestor loses the event.
    """

    def __init__(
        self,
        engine: AsyncEngine,
        redis: Redis,
        notifier: Notifier,
        addresses: Callable[[str], Mapping[str, str]],
    ) -> None:
        self._engine = engine
        self._redis = redis
        self._notifier = notifier
        self._addresses = addresses  # kind -> live channel name -> address book

    async def _admin_channels(self) -> tuple[int, list[str]]:
        """(admin channel rows in the DB, those already resolvable by the registry)."""
        async with self._engine.connect() as conn:
            rows = await topics_repo.list_admin_channels(conn)
        out: list[str] = []
        for user_id, kind, address in rows:
            name = channel_name(user_id, kind, address)
            try:
                known = name in self._addresses(kind)
            except ValueError:  # channel kind without an address book
                known = False
            if known:  # the registry snapshot is what the notifier resolves names from
                out.append(f"{kind}:{name}")
        return len(rows), out

    async def handle(self, payload: dict[str, Any]) -> None:
        ev = SourceHealthEvent.model_validate(payload)
        key = f"ops:{ev.source_id}:{ev.new_status}"
        if not await self._redis.set(key, 1, nx=True, ex=OPS_DEDUP_TTL_S):
            OPS_NOTIFICATIONS.labels(ev.new_status, "deduped").inc()
            log.info("ops_notification_deduped", source_id=ev.source_id, status=ev.new_status)
            return
        try:
            n_rows, channels = await self._admin_channels()
            if n_rows and not channels:
                # Admin channels exist but the registry snapshot has not caught up yet.
                raise RuntimeError("admin channels not yet in the registry snapshot")
            if not channels:
                # Nobody to tell: do not hold the dedup window for a later-added admin.
                await self._redis.delete(key)
                OPS_NOTIFICATIONS.labels(ev.new_status, "no_recipients").inc()
                log.warning("ops_notification_no_admin_channels", source_id=ev.source_id)
                return
            text = f"[newsagent] fonte {ev.source_id} {ev.old_status}\u2192{ev.new_status}: {ev.reason}"
            subject = f"newsagent: fonte {ev.source_id} {ev.new_status}"
            html = f"<p>{escape(text)}</p>"
            sent = 0
            for channel in channels:
                try:
                    await self._notifier.send(channel, subject, text, html)
                    sent += 1
                except Exception:
                    log.exception("ops_notification_send_failed", channel=channel)
            if sent == 0:
                raise RuntimeError("ops notification failed on every channel")
        except BaseException:
            await self._redis.delete(key)  # let the redelivery try again
            OPS_NOTIFICATIONS.labels(ev.new_status, "failed").inc()
            raise
        OPS_NOTIFICATIONS.labels(ev.new_status, "sent").inc()
        log.info("ops_notification_sent", source_id=ev.source_id, status=ev.new_status)
