"""Leader-locked cron scheduler: publishes one FetchJob per (topic, provider) on schedule."""

import asyncio
import uuid
from pathlib import Path

import structlog
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from newsagent.common.logging import bound_context
from newsagent.common.settings import utcnow
from newsagent.contracts.bus import EventBus
from newsagent.contracts.config import TopicsConfig, load_topics
from newsagent.contracts.events import FetchJob
from newsagent.contracts.streams import JOBS
from redis.asyncio import Redis

log = structlog.get_logger()

RENEW_INTERVAL_S = 10

# Renew if we own the key, otherwise try to take it (atomic).
_ACQUIRE_OR_RENEW = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
  return 1
end
if redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2]) then
  return 1
end
return 0
"""

_RELEASE = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""


class LeaderLock:
    def __init__(
        self,
        redis: Redis,
        key: str = "scheduler:leader",
        *,
        instance_id: str,
        ttl_ms: int = 30_000,
    ) -> None:
        self._redis = redis
        self.key = key
        self.instance_id = instance_id
        self.ttl_ms = ttl_ms

    async def acquire_or_renew(self) -> bool:
        res = await self._redis.eval(
            _ACQUIRE_OR_RENEW, 1, self.key, self.instance_id, str(self.ttl_ms)
        )
        return bool(res)

    async def release(self) -> None:
        await self._redis.eval(_RELEASE, 1, self.key, self.instance_id)


class Scheduler:
    def __init__(
        self, bus: EventBus, lock: LeaderLock, topics_path: Path, known_providers: set[str]
    ) -> None:
        self.bus = bus
        self.lock = lock
        self.topics_path = Path(topics_path)
        self.known_providers = known_providers
        self.is_leader = False
        self.scheduler: AsyncIOScheduler | None = None
        # An invalid initial config must stop the service from starting.
        self.config: TopicsConfig = load_topics(self.topics_path, known_providers)

    def build_jobs(self, config: TopicsConfig) -> list[tuple[str, str, str]]:
        return sorted(
            (t.id, provider, t.schedule) for t in config.topics for provider in t.providers
        )

    async def renew_leadership(self) -> bool:
        self.is_leader = await self.lock.acquire_or_renew()
        return self.is_leader

    async def renew_loop(self, stop: asyncio.Event, interval_s: float = RENEW_INTERVAL_S) -> None:
        while not stop.is_set():
            try:
                was = self.is_leader
                await self.renew_leadership()
                if was != self.is_leader:
                    log.info("leadership_changed", is_leader=self.is_leader)
            except Exception:
                # Cannot confirm ownership: stop publishing until the next successful renew.
                self.is_leader = False
                log.exception("leadership_renew_failed")
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval_s)
            except TimeoutError:
                pass

    async def emit(self, topic_id: str, provider: str) -> None:
        if not self.is_leader:
            return
        try:
            topic = self.config.topic(topic_id)
        except Exception:  # noqa: BLE001 - topic removed from config since scheduling
            topic = None
        if topic is None or provider not in topic.providers:
            log.warning("emit_skipped_unknown_job", topic_id=topic_id, provider=provider)
            return
        job = FetchJob(
            job_id=uuid.uuid4().hex,
            topic_id=topic_id,
            provider=provider,
            params=dict(topic.providers[provider]),
            requested_at=utcnow(),
        )
        with bound_context(trace_id=job.job_id):
            await self.bus.publish(JOBS, job)
        log.info("job_published", topic_id=topic_id, provider=provider, job_id=job.job_id)

    def _schedule_all(self) -> None:
        assert self.scheduler is not None
        self.scheduler.remove_all_jobs()
        for topic_id, provider, cron in self.build_jobs(self.config):
            self.scheduler.add_job(
                self.emit,
                CronTrigger.from_crontab(cron, timezone="UTC"),
                args=[topic_id, provider],
                id=f"{topic_id}:{provider}",
                replace_existing=True,
                coalesce=True,
                max_instances=1,
                misfire_grace_time=60,
            )

    def reload(self) -> bool:
        try:
            config = load_topics(self.topics_path, self.known_providers)
        except Exception as exc:  # noqa: BLE001 - any parse/validation/OS error keeps old config
            log.error("config_reload_failed", error=str(exc))
            return False
        self.config = config
        if self.scheduler is not None:
            self._schedule_all()
        log.info("config_reloaded", jobs=len(self.build_jobs(config)))
        return True

    async def start(self) -> None:
        self.scheduler = AsyncIOScheduler(timezone="UTC")
        self._schedule_all()
        self.scheduler.start()

    async def shutdown(self) -> None:
        if self.scheduler is not None:
            self.scheduler.shutdown(wait=False)
            self.scheduler = None
