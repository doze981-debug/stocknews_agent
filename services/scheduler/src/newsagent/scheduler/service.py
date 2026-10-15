"""DB-driven scheduler: per-source fetch jobs, per-topic query jobs and report requests.

Delivery semantics (at-least-once, never lose): in every step the due rows are selected with
`FOR UPDATE SKIP LOCKED`, `next_*` is advanced, the jobs are published to the bus and only then
the transaction commits. A publish failure rolls the whole step back, so the rows stay due and are
retried on the next tick (jobs already published are re-sent: a duplicate). A crash between the
publish and the commit has the same effect. Duplicates are harmless downstream: fetches dedup on
`seen:{article_id}` and the reporter is idempotent on `unique(topic_id, window_end)`. The opposite
order (commit, then publish) could silently lose a report request, which is worse.
"""

import asyncio
import random
import uuid
from collections import defaultdict
from collections.abc import Callable
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import structlog
from newsagent.common.db import topics_repo as tr
from newsagent.common.db.schema import sources, topic_profiles, topic_runs, topic_sources, topics
from newsagent.common.logging import bound_context
from newsagent.common.metrics import SCHEDULER_JOBS, SCHEDULER_TICK_ERRORS
from newsagent.common.registry import provider_map
from newsagent.common.settings import utcnow
from newsagent.contracts import streams
from newsagent.contracts.bus import EventBus
from newsagent.contracts.events import FetchJobV2, ProfileRequest, ReportRequest
from newsagent.contracts.topics import TopicProfile, next_report_after, parse_report_every
from redis.asyncio import Redis
from sqlalchemy import and_, exists, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

log = structlog.get_logger()

RENEW_INTERVAL_S = 10
DEGRADED_FACTOR = 4
JITTER = (0.9, 1.1)
PROFILING_STALL = timedelta(minutes=15)  # a topic still `profiling` after this is re-requested
MAX_PROFILE_SWEEPS = 3  # re-requests before the topic is given up as `error`
SWEEP_RUN_KIND = "profile_sweep"
PROFILING_STALLED_REASON = "profiling_stalled: no profile after {n} automatic retries"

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


def _check_tz(tz: str) -> None:
    try:
        ZoneInfo(tz)
    except (ZoneInfoNotFoundError, ValueError, OSError) as exc:
        raise ValueError(f"unknown timezone {tz!r}") from exc


def _next_report_slot(report_every: str, tz: str, scheduled: datetime, now: datetime) -> datetime:
    """First occurrence of the schedule strictly after `now` (single step, no walk)."""
    schedule = parse_report_every(report_every)
    _check_tz(tz)  # consistent ValueError for an unknown tz, whatever the schedule kind
    if schedule.kind == "interval":
        assert schedule.period_s is not None
        step = timedelta(seconds=schedule.period_s)
        missed = (now - scheduled) // step + 1
        return scheduled + step * max(1, missed)
    return next_report_after(schedule, tz, now)


def _row_failed(kind: str, **ctx: str) -> None:
    SCHEDULER_TICK_ERRORS.labels(kind=kind).inc()
    log.exception("scheduler_row_skipped", kind=kind, **ctx)


class DbScheduler:
    def __init__(
        self,
        engine: AsyncEngine,
        bus: EventBus,
        lock: LeaderLock,
        clock: Callable[[], datetime] = utcnow,
        batch: int = 200,
        rng: random.Random | None = None,
    ) -> None:
        self.engine = engine
        self.bus = bus
        self.lock = lock
        self.clock = clock
        self.batch = batch
        self.rng = rng or random.Random()
        self.is_leader = False

    # ------------------------------------------------------------------ leadership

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

    # ------------------------------------------------------------------ loop

    async def run(self, stop: asyncio.Event, every_s: float = 30) -> None:
        while not stop.is_set():
            if self.is_leader:
                try:
                    counts = await self.tick()
                    if any(counts.values()):
                        log.info("scheduler_tick", **counts)
                except Exception:
                    log.exception("scheduler_tick_failed")
            try:
                await asyncio.wait_for(stop.wait(), timeout=every_s)
            except TimeoutError:
                pass

    async def tick(self) -> dict[str, int]:
        steps = (
            ("source_jobs", "source", self._source_jobs),
            ("query_jobs", "query", self._query_jobs),
            ("reports", "report", self._reports),
            ("profile_sweeps", "profile_sweep", self._profiling_sweep),
        )
        counts: dict[str, int] = {}
        for name, kind, step in steps:
            if not self.is_leader:  # leadership lost mid-tick: stop publishing
                counts[name] = 0
                continue
            try:
                async with self.engine.begin() as conn:
                    counts[name] = await step(conn, self.clock())
            except Exception:
                # Rolled back: the rows stay due and are retried; other steps still run.
                counts[name] = 0
                SCHEDULER_TICK_ERRORS.labels(kind=kind).inc()
                log.exception("scheduler_step_failed", step=name)
            else:
                SCHEDULER_JOBS.labels(kind=kind).inc(counts[name])
        return counts

    def _jitter(self, seconds: float) -> timedelta:
        return timedelta(seconds=seconds * self.rng.uniform(*JITTER))

    async def _publish(
        self, stream: str, event: FetchJobV2 | ReportRequest | ProfileRequest, trace: str
    ) -> None:
        with bound_context(trace_id=trace):
            await self.bus.publish(stream, event)

    # ------------------------------------------------------------------ step 1: sources

    async def _source_jobs(self, conn: AsyncConnection, now: datetime) -> int:
        subscribed = and_(
            topics.c.id == topic_sources.c.topic_id,
            topics.c.active_profile_version == topic_sources.c.profile_version,
            topics.c.status == "active",
        )
        has_subscriber = exists().where(topic_sources.c.source_id == sources.c.id, subscribed)
        due = (
            select(
                sources.c.id,
                sources.c.provider,
                sources.c.config,
                sources.c.status,
                sources.c.min_interval_s,
            )
            .where(
                sources.c.status.in_(("active", "degraded")),
                # A never-fetched source (NULL) is due immediately.
                or_(sources.c.next_fetch_at.is_(None), sources.c.next_fetch_at <= now),
                has_subscriber,
            )
            .order_by(sources.c.next_fetch_at.asc().nulls_first(), sources.c.id)
            .limit(self.batch)
            .with_for_update(of=sources, skip_locked=True, key_share=True)
        )
        rows = (await conn.execute(due)).mappings().all()
        if not rows:
            return 0
        subs: dict[str, list[tuple[str, int]]] = defaultdict(list)
        sub_rows = await conn.execute(
            select(topic_sources.c.source_id, topics.c.id, topics.c.fetch_every_s)
            .select_from(topic_sources.join(topics, subscribed))
            .where(topic_sources.c.source_id.in_([r["id"] for r in rows]))
            .order_by(topics.c.id)
        )
        for source_id, topic_id, fetch_every in sub_rows:
            subs[source_id].append((topic_id, fetch_every))

        published = 0
        for r in rows:
            members = subs[r["id"]]
            if not members:  # subscribers vanished between the two reads
                continue
            try:
                interval = max(r["min_interval_s"], min(f for _, f in members))
                if r["status"] == "degraded":
                    interval *= DEGRADED_FACTOR
                job = FetchJobV2(
                    job_id=uuid.uuid4().hex,
                    provider=r["provider"],
                    source_id=r["id"],
                    topic_ids=[t for t, _ in members],
                    params=dict(r["config"]),
                    requested_at=now,
                )
            except Exception:  # noqa: BLE001 - poison row: skip it, never block the batch
                _row_failed("source", source_id=r["id"])
                continue
            await conn.execute(
                update(sources)
                .where(sources.c.id == r["id"])
                .values(next_fetch_at=now + self._jitter(interval))
            )
            await self._publish(streams.JOBS, job, job.job_id)
            published += 1
        return published

    # ------------------------------------------------------------------ step 2: queries

    async def _query_jobs(self, conn: AsyncConnection, now: datetime) -> int:
        due = (
            select(topics.c.id, topics.c.fetch_every_s, topic_profiles.c.profile)
            .select_from(
                topics.join(
                    topic_profiles,
                    and_(
                        topic_profiles.c.topic_id == topics.c.id,
                        topic_profiles.c.version == topics.c.active_profile_version,
                    ),
                )
            )
            .where(topics.c.status == "active", topics.c.next_query_fetch_at <= now)
            .order_by(topics.c.next_query_fetch_at, topics.c.id)
            .limit(self.batch)
            .with_for_update(of=topics, skip_locked=True, key_share=True)
        )
        published = 0
        for r in (await conn.execute(due)).mappings().all():
            try:
                profile = TopicProfile.model_validate(r["profile"])
                jobs = [
                    FetchJobV2(
                        job_id=uuid.uuid4().hex,
                        provider=provider,
                        source_id=None,
                        topic_ids=[r["id"]],
                        params=params,
                        requested_at=now,
                    )
                    for provider, params in provider_map(profile, r["fetch_every_s"]).items()
                ]
            except Exception:  # noqa: BLE001 - corrupt profile: skip this topic, keep the others going
                _row_failed("query", topic_id=r["id"])
                continue
            await conn.execute(
                update(topics)
                .where(topics.c.id == r["id"])
                .values(next_query_fetch_at=now + self._jitter(r["fetch_every_s"]))
            )
            for job in jobs:
                await self._publish(streams.JOBS, job, job.job_id)
                published += 1
        return published

    # ------------------------------------------------------------------ step 3: reports

    async def _reports(self, conn: AsyncConnection, now: datetime) -> int:
        due = (
            select(topics.c.id, topics.c.report_every, topics.c.report_tz, topics.c.next_report_at)
            .where(topics.c.status == "active", topics.c.next_report_at <= now)
            .order_by(topics.c.next_report_at, topics.c.id)
            .limit(self.batch)
            .with_for_update(skip_locked=True, key_share=True)
        )
        published = 0
        for r in (await conn.execute(due)).mappings().all():
            scheduled = r["next_report_at"]
            try:
                following = _next_report_slot(r["report_every"], r["report_tz"], scheduled, now)
                request = ReportRequest(topic_id=r["id"], scheduled_at=scheduled)
            except Exception:  # noqa: BLE001 - invalid tz / schedule: must not crash or block the tick
                _row_failed("report", topic_id=r["id"])
                continue
            await conn.execute(
                update(topics).where(topics.c.id == r["id"]).values(next_report_at=following)
            )
            # One request for the FIRST missed slot: catch-up without a burst.
            await self._publish(streams.REPORT_REQUESTS, request, r["id"])
            published += 1
        return published

    # ------------------------------------------------------------------ step 4: profiling sweep

    async def _profiling_sweep(self, conn: AsyncConnection, now: datetime) -> int:
        """Recover topics stuck in `profiling` (their ProfileRequest was lost or DLQ'd).

        A topic whose `updated_at` is older than PROFILING_STALL gets a new
        ProfileRequest(regenerate, attempt=n), and `updated_at` is bumped so the next sweep
        waits another PROFILING_STALL. Sweeps are counted as `topic_runs(kind='profile_sweep')`
        since the topic's last profiler run; after MAX_PROFILE_SWEEPS the topic is set to
        `error` with a `status_reason` the owner sees in GET /v1/topics/{id}.
        """
        due = (
            select(topics.c.id)
            .where(topics.c.status == "profiling", topics.c.updated_at < now - PROFILING_STALL)
            .order_by(topics.c.updated_at, topics.c.id)
            .limit(self.batch)
            .with_for_update(skip_locked=True, key_share=True)
        )
        ids = list((await conn.execute(due)).scalars())
        if not ids:
            return 0
        counts = await self._sweep_counts(conn, ids)
        published = 0
        for topic_id in ids:
            n = counts.get(topic_id, 0)
            if n >= MAX_PROFILE_SWEEPS:
                reason = PROFILING_STALLED_REASON.format(n=n)
                await tr.update_topic(
                    conn, topic_id, status="error", status_reason=reason, updated_at=now
                )
                await tr.add_topic_run(
                    conn, topic_id, "profile", now, now, "error", {"error": reason, "sweeps": n}
                )
                log.error("topic_profiling_stalled", topic_id=topic_id, sweeps=n)
                continue
            request = ProfileRequest(
                topic_id=topic_id, reason="regenerate", requested_at=now, attempt=n + 1
            )
            await tr.update_topic(conn, topic_id, updated_at=now)
            await tr.add_topic_run(
                conn, topic_id, SWEEP_RUN_KIND, now, now, "requested", {"attempt": n + 1}
            )
            await self._publish(streams.PROFILE_REQUESTS, request, topic_id)
            log.warning("topic_profiling_swept", topic_id=topic_id, attempt=n + 1)
            published += 1
        return published

    async def _sweep_counts(self, conn: AsyncConnection, ids: list[str]) -> dict[str, int]:
        """Sweeps per topic since its last profiler run (any outcome resets the count)."""
        runs = topic_runs.alias("r")
        prof = topic_runs.alias("p")
        last_profile = (
            select(func.max(prof.c.started_at))
            .where(prof.c.topic_id == runs.c.topic_id, prof.c.kind == "profile")
            .scalar_subquery()
        )
        stmt = (
            select(runs.c.topic_id, func.count())
            .where(
                runs.c.topic_id.in_(ids),
                runs.c.kind == SWEEP_RUN_KIND,
                or_(last_profile.is_(None), runs.c.started_at > last_profile),
            )
            .group_by(runs.c.topic_id)
        )
        return {tid: int(n) for tid, n in (await conn.execute(stmt)).all()}
