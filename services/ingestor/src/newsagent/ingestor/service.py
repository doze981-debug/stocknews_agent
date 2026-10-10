"""Ingestor: consumes fetch jobs, queries providers, dedups and publishes raw articles."""

from collections.abc import Callable
from datetime import datetime

import httpx
import structlog
from newsagent.common.circuit import CircuitBreaker
from newsagent.common.metrics import ARTICLES_FETCHED, DEDUP_EXACT, PROVIDER_ERRORS
from newsagent.common.ratelimit import TokenBucket
from newsagent.common.settings import utcnow
from newsagent.common.urls import article_id_for, canonicalize_url, source_domain
from newsagent.contracts.bus import EventBus
from newsagent.contracts.config import TopicsConfig
from newsagent.contracts.events import FetchJob, RawArticle, TopicLink
from newsagent.contracts.streams import LINKS, RAW
from newsagent.plugins.provider import ProviderItem, SourceProvider
from redis.asyncio import Redis

SEEN_TTL_S = 7 * 24 * 3600

log = structlog.get_logger(__name__)


class Ingestor:
    def __init__(
        self,
        bus: EventBus,
        redis: Redis,
        config: TopicsConfig,
        providers: dict[str, SourceProvider],
        http: httpx.AsyncClient,
        clock: Callable[[], datetime] = utcnow,
    ) -> None:
        self._bus = bus
        self._redis = redis
        self._config = config
        self._providers = providers
        self._http = http
        self._clock = clock
        self._buckets: dict[str, TokenBucket | None] = {}
        self._breakers: dict[str, CircuitBreaker] = {}

    def _breaker(self, provider: str) -> CircuitBreaker:
        if provider not in self._breakers:
            self._breakers[provider] = CircuitBreaker(self._redis, provider)
        return self._breakers[provider]

    def _bucket(self, provider: str) -> TokenBucket | None:
        if provider not in self._buckets:
            limit = self._config.provider_limits.get(provider)
            if limit is None:
                log.warning("no_rate_limit_configured", provider=provider)
                self._buckets[provider] = None
            else:
                self._buckets[provider] = TokenBucket(
                    self._redis, f"rl:{provider}", limit.rate_per_minute, limit.burst
                )
        return self._buckets[provider]

    async def handle_job(self, payload: dict) -> None:
        job = FetchJob.model_validate(payload)  # ValidationError -> poison, DLQ'd by the worker
        try:
            topic = self._config.topic(job.topic_id)
        except KeyError:
            log.warning("unknown_topic", topic_id=job.topic_id, job_id=job.job_id)
            return
        provider = self._providers.get(job.provider)
        if provider is None:
            log.warning("unknown_provider", provider=job.provider, job_id=job.job_id)
            return

        breaker = self._breaker(job.provider)
        if await breaker.is_open():
            log.info("circuit_open_skip", provider=job.provider, topic_id=job.topic_id)
            return

        bucket = self._bucket(job.provider)
        if bucket is not None:
            await bucket.acquire()

        try:
            items = await provider.fetch(topic, job.params, self._http)
        except Exception as exc:  # noqa: BLE001 - next scheduled cycle retries
            await breaker.record_failure()
            PROVIDER_ERRORS.labels(job.provider).inc()
            log.warning(
                "provider_fetch_failed",
                provider=job.provider,
                topic_id=job.topic_id,
                error=repr(exc),
            )
            return
        await breaker.record_success()

        for item in items:
            await self._process_item(job, item)
        ARTICLES_FETCHED.labels(job.provider).inc(len(items))

    async def _process_item(self, job: FetchJob, item: ProviderItem) -> None:
        # Build and validate everything before touching Redis: a bad item must not mark
        # the article as seen.
        try:
            title = item.title.strip()
            if not title:
                return
            canonical = canonicalize_url(item.url)
            article_id = article_id_for(canonical)
            now = self._clock()
            raw = RawArticle(
                article_id=article_id,
                topic_ids=[job.topic_id],
                provider=job.provider,
                source_domain=source_domain(canonical),
                url=canonical,
                title=title,
                summary=item.summary,
                published_at=item.published_at,
                ingested_at=now,
                provider_payload=item.payload,
            )
            link = TopicLink(article_id=article_id, topic_id=job.topic_id, linked_at=now)
        except ValueError as exc:  # includes pydantic ValidationError
            log.info("item_skipped", url=item.url, provider=job.provider, error=str(exc))
            return

        key = f"seen:{article_id}"
        # One MULTI/EXEC so concurrent handlers see consistent SADD/SCARD results.
        async with self._redis.pipeline(transaction=True) as pipe:
            pipe.sadd(key, job.topic_id)
            pipe.expire(key, SEEN_TTL_S, nx=True)  # fixed 7-day window from first sighting
            pipe.scard(key)
            added, _, size = await pipe.execute()
        if not added:
            DEDUP_EXACT.inc()
            return
        try:
            await self._bus.publish(RAW if size == 1 else LINKS, raw if size == 1 else link)
        except Exception:
            # Undo the "seen" mark so the redelivered job publishes the article again.
            try:
                await self._redis.srem(key, job.topic_id)
            except Exception:
                log.exception("seen_rollback_failed", article_id=article_id)
            raise
