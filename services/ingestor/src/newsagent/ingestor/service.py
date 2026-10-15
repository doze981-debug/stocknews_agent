"""Ingestor: consumes fetch jobs, queries providers, dedups and publishes raw articles.

Accepts FetchJob v1 (one topic) and v2 (one fetch serving several topics, optionally for a
catalog source). Topic configuration is read live through `config_provider` (the
TopicRegistry snapshot); catalog-source fetches are recorded in `source_fetches`.
"""

import re
import time
from collections.abc import Awaitable, Callable
from datetime import datetime

import httpx
import structlog
from newsagent.common.circuit import CircuitBreaker
from newsagent.common.db import topics_repo
from newsagent.common.db.schema import sources
from newsagent.common.logging import bind_context
from newsagent.common.metrics import (
    ARTICLES_FETCHED,
    DEDUP_EXACT,
    PROVIDER_ERRORS,
    SOURCE_FETCH_TOTAL,
    SOURCES_DEGRADED,
)
from newsagent.common.ratelimit import TokenBucket
from newsagent.common.settings import utcnow
from newsagent.common.urls import article_id_for, canonicalize_url, source_domain
from newsagent.contracts.bus import EventBus
from newsagent.contracts.config import TopicsConfig
from newsagent.contracts.events import (
    FetchJobV2,
    RawArticle,
    SourceHealthEvent,
    TopicLink,
    parse_fetch_job,
)
from newsagent.contracts.streams import LINKS, OPS, RAW
from newsagent.plugins.provider import Disallowed, ProviderItem, SourceProvider
from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine

SEEN_TTL_S = 7 * 24 * 3600
MAX_ERROR_CHARS = 500
UNKNOWN_SOURCE = "unknown"  # metric label for source ids absent from the catalog
ROBOTS_DISABLED_REASON = "robots.txt disallows fetching this source"
REFRESH_ON_MISS_EVERY_S = 5.0  # at most one registry refresh per this many seconds on a miss

_URL_QUERY_RE = re.compile(r"\?[^\s'\")>]*")  # query strings may carry API keys
_URL_USERINFO_RE = re.compile(r"(?<=//)[^\s/@'\")>]+@")  # user:pass@host
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f\x85\u2028\u2029]+")

log = structlog.get_logger(__name__)


def _health_reason(new_status: str, error: str | None) -> str:
    """Operator-facing reason: the (already truncated) fetch error with URL credentials/queries masked and control characters collapsed."""
    if error:
        masked = _URL_USERINFO_RE.sub("***@", _URL_QUERY_RE.sub("?…", error))
        return _CONTROL_RE.sub(" ", masked)[:MAX_ERROR_CHARS]
    if new_status == "active":
        return "recovered: fetch returned items"
    return "no new items for over 24h"


def _no_version(_topic_id: str) -> int | None:
    return None


class Ingestor:
    def __init__(
        self,
        bus: EventBus,
        redis: Redis,
        config_provider: Callable[[], TopicsConfig],
        providers: dict[str, SourceProvider],
        http: httpx.AsyncClient,
        engine: AsyncEngine | None = None,
        clock: Callable[[], datetime] = utcnow,
        *,
        profile_version: Callable[[str], int | None] = _no_version,
        catalog_http: httpx.AsyncClient | None = None,
        refresh: Callable[[], Awaitable[None]] | None = None,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._bus = bus
        self._redis = redis
        self._config = config_provider
        self._providers = providers  # one instance per provider, reused (per-instance gates)
        self._http = http
        # Only catalog-source jobs may reach internal services (e.g. rsshub); query jobs never.
        self._catalog_http = catalog_http or http
        self._engine = engine
        self._clock = clock
        self._profile_version = profile_version
        self._buckets: dict[str, TokenBucket | None] = {}
        self._breakers: dict[str, CircuitBreaker] = {}
        # A job may name a topic activated after the last registry snapshot (the scheduler
        # can be faster than the topic event): refresh once, rate-limited, before dropping it.
        self._refresh = refresh
        self._monotonic = monotonic
        self._last_refresh: float | None = None

    async def _refresh_on_miss(self) -> bool:
        if self._refresh is None:
            return False
        now = self._monotonic()
        if self._last_refresh is not None and now - self._last_refresh < REFRESH_ON_MISS_EVERY_S:
            return False
        self._last_refresh = now
        try:
            await self._refresh()
        except Exception:
            log.exception("registry_refresh_on_miss_failed")
            return False
        return True

    def _breaker(self, provider: str, source_id: str | None = None) -> CircuitBreaker:
        # Source jobs get one breaker per source: a broken site must not open the circuit for
        # every other source of the same provider. Query jobs keep the per-provider breaker.
        name = provider if source_id is None else f"{provider}:{source_id}"
        if name not in self._breakers:
            self._breakers[name] = CircuitBreaker(self._redis, name)
        return self._breakers[name]

    def _bucket(self, provider: str, config: TopicsConfig) -> TokenBucket | None:
        if provider not in self._buckets:
            limit = config.provider_limits.get(provider)
            if limit is None:
                log.warning("no_rate_limit_configured", provider=provider)
                self._buckets[provider] = None
            else:
                self._buckets[provider] = TokenBucket(
                    self._redis, f"rl:{provider}", limit.rate_per_minute, limit.burst
                )
        return self._buckets[provider]

    async def handle_job(self, payload: dict) -> None:
        job = parse_fetch_job(payload)  # ValidationError -> poison, DLQ'd by the worker
        if job.source_id is not None:
            bind_context(source_id=job.source_id)
        config = self._config()  # one consistent snapshot for the whole job
        topic_ids = list(dict.fromkeys(job.topic_ids))
        known = {t.id for t in config.topics}
        if any(t not in known for t in topic_ids) and await self._refresh_on_miss():
            config = self._config()
            known = {t.id for t in config.topics}
        valid = [t for t in topic_ids if t in known]
        dropped = [t for t in topic_ids if t not in known]
        if dropped:
            log.warning("unknown_topics_ignored", topic_ids=dropped, job_id=job.job_id)
        if not valid:
            # Deleted/paused topics or a stale job: ack without fetching (never DLQ).
            log.info("job_without_valid_topics_acked", job_id=job.job_id)
            return
        topic = config.topic(valid[0])  # query params come from the job; topic is context
        provider = self._providers.get(job.provider)
        if provider is None:
            log.warning("unknown_provider", provider=job.provider, job_id=job.job_id)
            return

        breaker = self._breaker(job.provider, job.source_id)
        if await breaker.is_open():
            log.info("circuit_open_skip", provider=job.provider, topic_ids=valid)
            return

        bucket = self._bucket(job.provider, config)
        if bucket is not None:
            await bucket.acquire()

        started = self._clock()
        try:
            http = self._catalog_http if job.source_id is not None else self._http
            items = await provider.fetch(topic, job.params, http)
        except Disallowed as exc:
            # robots.txt refusal: recorded as a source error, but not a breaker failure. A
            # forbidden source is disabled with the reason (spec 5.5); a temporarily
            # unavailable robots.txt (5xx/429) only counts as a failed fetch.
            PROVIDER_ERRORS.labels(job.provider).inc()
            log.warning(
                "provider_fetch_disallowed",
                provider=job.provider,
                topic_ids=valid,
                source_id=job.source_id,
                error=repr(exc),
                temporary=exc.temporary,
            )
            await self._record(
                job,
                started,
                "error",
                0,
                f"robots: {exc}"[:MAX_ERROR_CHARS],
                disable_reason=None if exc.temporary else ROBOTS_DISABLED_REASON,
            )
            return
        except Exception as exc:  # noqa: BLE001 - next scheduled cycle retries (job acked)
            await breaker.record_failure()
            PROVIDER_ERRORS.labels(job.provider).inc()
            log.warning(
                "provider_fetch_failed",
                provider=job.provider,
                topic_ids=valid,
                source_id=job.source_id,
                error=repr(exc),
            )
            await self._record(job, started, "error", 0, repr(exc)[:MAX_ERROR_CHARS])
            return
        await breaker.record_success()
        await self._record(job, started, "ok", len(items), None)

        versions = {t: v for t in valid if (v := self._profile_version(t)) is not None}
        for item in items:
            await self._process_item(job, valid, versions, item)
        ARTICLES_FETCHED.labels(job.provider).inc(len(items))

    async def _record(
        self,
        job: FetchJobV2,
        started: datetime,
        status: str,
        n_items: int,
        error: str | None,
        *,
        disable_reason: str | None = None,
    ) -> None:
        """Source health bookkeeping (best effort: it never fails or retries the job).

        The metric is labelled with the source id only once the source is known to exist in
        the catalog (otherwise "unknown"), so stale or bogus ids cannot grow its cardinality.
        """
        if job.source_id is None:
            return
        label = UNKNOWN_SOURCE
        try:
            if self._engine is None:
                return
            async with self._engine.begin() as conn:
                previous = (
                    await conn.execute(
                        select(sources.c.status)
                        .where(sources.c.id == job.source_id)
                        .with_for_update()
                    )
                ).scalar_one_or_none()
                if previous is None:
                    log.warning("source_fetch_unknown_source", source_id=job.source_id)
                    return
                label = job.source_id
                transition = await topics_repo.record_source_fetch(
                    conn,
                    job.source_id,
                    started,
                    self._clock(),
                    status,
                    n_items,
                    error,
                    disable_reason=disable_reason,
                )
                degraded = (
                    await conn.execute(
                        select(func.count())
                        .select_from(sources)
                        .where(sources.c.status == "degraded")
                    )
                ).scalar_one()
            SOURCES_DEGRADED.set(degraded)
            if transition is not None:
                old, new = transition
                if new == "degraded":
                    log.warning("source_degraded", source_id=job.source_id, status=status)
                elif new == "disabled":
                    log.warning("source_disabled", source_id=job.source_id, reason=disable_reason)
                await self._publish_health(job.source_id, old, new, error)
        except Exception:
            log.exception("source_fetch_record_failed", source_id=job.source_id)
        finally:
            SOURCE_FETCH_TOTAL.labels(label, status).inc()

    async def _publish_health(self, source_id: str, old: str, new: str, error: str | None) -> None:
        """Announce a status transition on `news.ops` (best effort, never affects the flow)."""
        try:
            await self._bus.publish(
                OPS,
                SourceHealthEvent(
                    source_id=source_id,
                    old_status=old,
                    new_status=new,
                    reason=_health_reason(new, error),
                    at=self._clock(),
                ),
            )
        except Exception:
            log.exception("source_health_publish_failed", source_id=source_id)

    async def _process_item(
        self, job: FetchJobV2, topic_ids: list[str], versions: dict[str, int], item: ProviderItem
    ) -> None:
        # Build and validate everything before touching Redis: a bad item must not mark
        # the article as seen.
        try:
            title = item.title.strip()
            if not title:
                return
            canonical = canonicalize_url(item.url)
            article_id = article_id_for(canonical)
            now = self._clock()
            domain = source_domain(canonical)
            RawArticle(  # validate once with every topic; the published one is built below
                article_id=article_id,
                topic_ids=topic_ids,
                provider=job.provider,
                source_domain=domain,
                url=canonical,
                title=title,
                summary=item.summary,
                published_at=item.published_at,
                ingested_at=now,
                provider_payload=item.payload,
            )
        except ValueError as exc:  # includes pydantic ValidationError
            log.info("item_skipped", url=item.url, provider=job.provider, error=str(exc))
            return

        key = f"seen:{article_id}"
        # One MULTI/EXEC so concurrent handlers see consistent membership results.
        async with self._redis.pipeline(transaction=True) as pipe:
            pipe.scard(key)
            pipe.smismember(key, topic_ids)
            pipe.sadd(key, *topic_ids)
            pipe.expire(key, SEEN_TTL_S, nx=True)  # fixed 7-day window from first sighting
            size_before, members, _, _ = await pipe.execute()
        new = [t for t, m in zip(topic_ids, members, strict=True) if not m]
        DEDUP_EXACT.inc(len(topic_ids) - len(new))
        if not new:
            return
        try:
            if size_before == 0:
                raw = RawArticle(
                    article_id=article_id,
                    topic_ids=new,
                    provider=job.provider,
                    source_domain=domain,
                    url=canonical,
                    title=title,
                    summary=item.summary,
                    published_at=item.published_at,
                    ingested_at=now,
                    provider_payload=item.payload,
                    profile_versions={t: versions[t] for t in new if t in versions},
                )
                await self._bus.publish(RAW, raw)
            else:
                for t in new:
                    link = TopicLink(
                        article_id=article_id,
                        topic_id=t,
                        linked_at=now,
                        profile_version=versions.get(t),
                    )
                    await self._bus.publish(LINKS, link)
        except Exception:
            # Undo the "seen" marks so the redelivered job publishes the article again.
            try:
                await self._redis.srem(key, *new)
            except Exception:
                log.exception("seen_rollback_failed", article_id=article_id)
            raise
