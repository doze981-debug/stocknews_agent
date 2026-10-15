import asyncio
import random
from datetime import UTC, datetime, timedelta

import pytest
from newsagent.common.db import topics_repo as tr
from newsagent.common.db.schema import sources, topic_runs, topics
from newsagent.contracts import streams
from newsagent.contracts.events import FetchJobV2, ProfileRequest, ReportRequest
from newsagent.contracts.topics import SourceSpec, TopicProfile
from newsagent.scheduler.service import MAX_PROFILE_SWEEPS, DbScheduler, LeaderLock
from sqlalchemy import select, text, update

pytestmark = pytest.mark.integration

NOW = datetime(2026, 3, 1, 12, 0, tzinfo=UTC)


class RecordingBus:
    def __init__(self, delay: float = 0.0, fail_on: str | None = None) -> None:
        self.published: list[tuple[str, object]] = []
        self.delay = delay
        self.fail_on = fail_on

    async def publish(self, stream: str, event) -> str:
        if self.delay:
            await asyncio.sleep(self.delay)
        if stream == self.fail_on:
            raise RuntimeError("bus down")
        self.published.append((stream, event))
        return "0-1"

    def of(self, stream: str) -> list:
        return [e for s, e in self.published if s == stream]


def profile(**kw) -> TopicProfile:
    base = {
        "description": "about alpha",
        "languages": ["en"],
        "queries": {"en": ["alpha beta", "gamma delta", "epsilon zeta"]},
        "keywords_must_any": ["alpha", "beta", "gamma", "delta", "epsilon"],
        "search_providers": ["google_news", "gdelt"],
    }
    base.update(kw)
    return TopicProfile(**base)


def spec(sid: str, min_interval_s: int = 900, status: str = "active") -> SourceSpec:
    return SourceSpec(
        id=sid,
        name=sid,
        domain=f"{sid}.example",
        family="press",
        authority="press",
        access="rss",
        provider="rss",
        config={"feeds": [f"https://{sid}.example/feed"]},
        min_interval_s=min_interval_s,
        status=status,
    )


async def seed_source(conn, sid, min_interval_s=900, status="active", next_fetch_at=None):
    await tr.upsert_source(conn, spec(sid, min_interval_s, status), "test")
    await conn.execute(
        update(sources)
        .where(sources.c.id == sid)
        .values(status=status, next_fetch_at=next_fetch_at)
    )


async def seed_topic(
    conn,
    owner,
    tid,
    *,
    status="active",
    source_ids=(),
    fetch_every_s=1800,
    report_every="1d",
    report_tz="Europe/Rome",
    next_query=NOW - timedelta(seconds=1),
    next_report=None,
):
    await tr.insert_topic(
        conn,
        tr.TopicRow(
            id=tid,
            owner_id=owner,
            subject="subject text",
            status=status,
            report_every=report_every,
            report_tz=report_tz,
            fetch_every_s=fetch_every_s,
            next_query_fetch_at=next_query,
            next_report_at=next_report,
            created_at=NOW,
            updated_at=NOW,
        ),
    )
    v = await tr.insert_profile(conn, tid, profile(), "about alpha", None, "test", {})
    await tr.activate_profile(conn, tid, v, list(source_ids))
    return v


@pytest.fixture
async def owner(conn):
    return (await tr.create_user(conn, "a@x.io")).id


def make(engine, redis, bus=None, instance_id="a", **kw):
    bus = bus or RecordingBus()
    sched = DbScheduler(
        engine,
        bus,
        LeaderLock(redis, instance_id=instance_id),
        clock=lambda: NOW,
        rng=random.Random(1),
        **kw,
    )
    sched.is_leader = True
    return sched, bus


async def next_fetch(engine, sid):
    async with engine.connect() as c:
        return (
            await c.execute(select(sources.c.next_fetch_at).where(sources.c.id == sid))
        ).scalar_one()


async def test_shared_source_one_job_three_topics(engine, redis, conn, owner):
    await seed_source(conn, "s1")
    for tid in ("t-1", "t-2", "t-3"):
        await seed_topic(conn, owner, tid, source_ids=["s1"], next_query=NOW + timedelta(hours=1))
    await conn.commit()
    sched, bus = make(engine, redis)
    counts = await sched.tick()
    assert counts == {"source_jobs": 1, "query_jobs": 0, "reports": 0, "profile_sweeps": 0}
    (job,) = bus.of(streams.JOBS)
    assert isinstance(job, FetchJobV2)
    assert job.source_id == "s1" and job.provider == "rss"
    assert job.topic_ids == ["t-1", "t-2", "t-3"]
    assert job.params == {"feeds": ["https://s1.example/feed"]}
    assert job.requested_at == NOW
    # not due again until after the advanced next_fetch_at
    assert (await sched.tick())["source_jobs"] == 0


async def test_two_schedulers_no_duplicate_jobs(engine, redis, conn, owner):
    for i in range(6):
        sid = f"s{i}"
        await seed_source(conn, sid)
        await seed_topic(
            conn,
            owner,
            f"t-{i}",
            source_ids=[sid],
            next_report=NOW - timedelta(minutes=1),
        )
    await conn.commit()
    # small batch + slow publish: both ticks genuinely overlap on separate connections
    a, bus_a = make(engine, redis, RecordingBus(delay=0.05), "a", batch=3)
    b, bus_b = make(engine, redis, RecordingBus(delay=0.05), "b", batch=3)
    ra, rb = await asyncio.gather(a.tick(), b.tick())
    for _ in range(2):  # drain the remainder (batch=3 per step)
        await asyncio.gather(a.tick(), b.tick())
    jobs = [j for bus in (bus_a, bus_b) for j in bus.of(streams.JOBS)]
    src = sorted(j.source_id for j in jobs if j.source_id)
    assert src == [f"s{i}" for i in range(6)]
    queries = sorted(j.topic_ids[0] + ":" + j.provider for j in jobs if j.source_id is None)
    assert queries == sorted(f"t-{i}:{p}" for i in range(6) for p in ("rss", "gdelt"))
    reqs = sorted(r.topic_id for bus in (bus_a, bus_b) for r in bus.of(streams.REPORT_REQUESTS))
    assert reqs == [f"t-{i}" for i in range(6)]
    # both did real work in the first concurrent round (locks were contended, not serialized away)
    assert ra["source_jobs"] > 0 and rb["source_jobs"] > 0


async def test_source_interval_respects_min_interval(engine, redis, conn, owner):
    await seed_source(conn, "slow", min_interval_s=21600)
    await seed_source(conn, "fast", min_interval_s=900)
    await seed_topic(conn, owner, "t-1", source_ids=["slow", "fast"], fetch_every_s=1800)
    await conn.commit()
    sched, _ = make(engine, redis)
    await sched.tick()
    slow = await next_fetch(engine, "slow")
    fast = await next_fetch(engine, "fast")
    assert NOW + timedelta(seconds=21600 * 0.9) <= slow <= NOW + timedelta(seconds=21600 * 1.1)
    # topic cadence (1800) > min_interval (900): the topic wins
    assert NOW + timedelta(seconds=1800 * 0.9) <= fast <= NOW + timedelta(seconds=1800 * 1.1)


async def test_interval_uses_fastest_subscribed_topic(engine, redis, conn, owner):
    await seed_source(conn, "s1", min_interval_s=900)
    await seed_topic(conn, owner, "t-1", source_ids=["s1"], fetch_every_s=3600)
    await seed_topic(conn, owner, "t-2", source_ids=["s1"], fetch_every_s=1200)
    await conn.commit()
    sched, _ = make(engine, redis)
    await sched.tick()
    nxt = await next_fetch(engine, "s1")
    assert NOW + timedelta(seconds=1200 * 0.9) <= nxt <= NOW + timedelta(seconds=1200 * 1.1)


async def test_degraded_source_interval_x4(engine, redis, conn, owner):
    await seed_source(conn, "s1", min_interval_s=900, status="degraded")
    await seed_topic(conn, owner, "t-1", source_ids=["s1"], fetch_every_s=900)
    await conn.commit()
    sched, _bus = make(engine, redis)
    assert (await sched.tick())["source_jobs"] == 1
    nxt = await next_fetch(engine, "s1")
    assert NOW + timedelta(seconds=3600 * 0.9) <= nxt <= NOW + timedelta(seconds=3600 * 1.1)


async def test_source_without_active_subscribers_untouched(engine, redis, conn, owner):
    await seed_source(conn, "orphan")
    await seed_source(conn, "disabled", status="disabled")
    await seed_topic(conn, owner, "t-1", source_ids=["disabled"])
    await conn.commit()
    sched, _bus = make(engine, redis)
    assert (await sched.tick())["source_jobs"] == 0
    assert await next_fetch(engine, "orphan") is None
    assert await next_fetch(engine, "disabled") is None


async def test_old_profile_version_not_subscribed(engine, redis, conn, owner):
    await seed_source(conn, "s1")
    await seed_topic(conn, owner, "t-1", source_ids=["s1"])
    v2 = await tr.insert_profile(conn, "t-1", profile(), "d", None, "user", {})
    await tr.activate_profile(conn, "t-1", v2, [])  # v2 drops s1
    await conn.commit()
    sched, _bus = make(engine, redis)
    assert (await sched.tick())["source_jobs"] == 0


async def test_query_jobs_per_search_provider(engine, redis, conn, owner):
    await seed_topic(conn, owner, "t-1", fetch_every_s=7200)
    await conn.commit()
    sched, bus = make(engine, redis)
    counts = await sched.tick()
    assert counts["query_jobs"] == 2
    jobs = {j.provider: j for j in bus.of(streams.JOBS)}
    assert set(jobs) == {"rss", "gdelt"}
    assert jobs["rss"].source_id is None and jobs["rss"].topic_ids == ["t-1"]
    assert jobs["rss"].params == {"google_news": True, "feeds": []}
    assert jobs["gdelt"].params == {"timespan": "2h"}
    async with engine.connect() as c:
        nxt = (await c.execute(select(topics.c.next_query_fetch_at))).scalar_one()
    assert NOW + timedelta(seconds=7200 * 0.9) <= nxt <= NOW + timedelta(seconds=7200 * 1.1)
    assert (await sched.tick())["query_jobs"] == 0


async def test_paused_topic_no_jobs_no_reports(engine, redis, conn, owner):
    await seed_source(conn, "s1")
    for tid, status in (("t-p", "paused"), ("t-d", "deleted"), ("t-f", "profiling")):
        await seed_topic(
            conn, owner, tid, status=status, source_ids=["s1"], next_report=NOW - timedelta(hours=1)
        )
    await conn.commit()
    sched, bus = make(engine, redis)
    assert await sched.tick() == {
        "source_jobs": 0,
        "query_jobs": 0,
        "reports": 0,
        "profile_sweeps": 0,
    }
    assert bus.published == []
    assert await next_fetch(engine, "s1") is None
    # a paused subscriber does not hide an active one
    await seed_topic(conn, owner, "t-a", source_ids=["s1"], next_query=NOW + timedelta(hours=1))
    await conn.commit()
    await sched.tick()
    (job,) = bus.of(streams.JOBS)
    assert job.topic_ids == ["t-a"]


async def test_report_catchup_single_request(engine, redis, conn, owner):
    first = NOW - timedelta(hours=5, minutes=30)  # slots at -5.5h .. -0.5h missed (6 of them)
    await seed_topic(
        conn,
        owner,
        "t-1",
        report_every="1h",
        next_report=first,
        next_query=NOW + timedelta(hours=1),
    )
    await conn.commit()
    sched, bus = make(engine, redis)
    assert (await sched.tick())["reports"] == 1
    (req,) = bus.of(streams.REPORT_REQUESTS)
    assert isinstance(req, ReportRequest)
    assert req.topic_id == "t-1" and req.scheduled_at == first
    async with engine.connect() as c:
        nxt = (await c.execute(select(topics.c.next_report_at))).scalar_one()
    assert nxt == NOW + timedelta(minutes=30)
    assert (await sched.tick())["reports"] == 0


async def test_cron_report_catchup_and_invalid_tz_does_not_crash(engine, redis, conn, owner):
    await seed_topic(
        conn,
        owner,
        "t-cron",
        report_every="cron:0 7 * * *",
        report_tz="UTC",
        next_report=datetime(2026, 2, 24, 7, 0, tzinfo=UTC),
        next_query=NOW + timedelta(hours=1),
    )
    await seed_topic(
        conn,
        owner,
        "t-bad",
        report_every="cron:0 7 * * *",
        report_tz="Mars/Olympus",
        next_report=NOW - timedelta(hours=1),
        next_query=NOW + timedelta(hours=1),
    )
    await conn.commit()
    sched, bus = make(engine, redis)
    assert (await sched.tick())["reports"] == 1
    (req,) = bus.of(streams.REPORT_REQUESTS)
    assert req.topic_id == "t-cron"
    async with engine.connect() as c:
        rows = dict((await c.execute(select(topics.c.id, topics.c.next_report_at))).all())
    assert rows["t-cron"] == datetime(2026, 3, 2, 7, 0, tzinfo=UTC)
    assert rows["t-bad"] == NOW - timedelta(hours=1)  # untouched


async def test_publish_failure_rolls_back_and_retries(engine, redis, conn, owner):
    await seed_source(conn, "s1")
    await seed_topic(conn, owner, "t-1", source_ids=["s1"], next_report=NOW - timedelta(minutes=1))
    await conn.commit()
    sched, bus = make(engine, redis, RecordingBus(fail_on=streams.REPORT_REQUESTS))
    counts = await sched.tick()
    assert counts["reports"] == 0 and counts["source_jobs"] == 1  # other steps still ran
    bus.fail_on = None
    assert (await sched.tick())["reports"] == 1  # nothing lost: still due


async def test_run_ticks_only_when_leader(engine, redis, conn, owner):
    await seed_topic(conn, owner, "t-1", next_report=NOW - timedelta(minutes=1))
    await conn.commit()
    sched, bus = make(engine, redis)
    sched.is_leader = False
    stop = asyncio.Event()
    task = asyncio.create_task(sched.run(stop, every_s=0.05))
    await asyncio.sleep(0.2)
    assert bus.published == []
    sched.is_leader = True
    await asyncio.sleep(0.2)
    stop.set()
    await task
    assert len(bus.of(streams.REPORT_REQUESTS)) == 1


async def test_corrupt_profile_skipped_others_scheduled(engine, redis, conn, owner):
    await seed_topic(conn, owner, "t-bad")
    await seed_topic(conn, owner, "t-ok")
    await conn.execute(
        text("UPDATE topic_profiles SET profile = '{\"x\": 1}' WHERE topic_id = 't-bad'")
    )
    await conn.commit()
    sched, bus = make(engine, redis)
    assert (await sched.tick())["query_jobs"] == 2
    assert {j.topic_ids[0] for j in bus.of(streams.JOBS)} == {"t-ok"}


async def test_cron_catchup_across_dst_switch_europe_rome(engine, redis, conn, owner):
    # Rome switches CET -> CEST on 2026-03-29: 07:00 local is 06:00Z before, 05:00Z after.
    now = datetime(2026, 3, 30, 12, 0, tzinfo=UTC)
    await seed_topic(
        conn,
        owner,
        "t-1",
        report_every="cron:0 7 * * *",
        report_tz="Europe/Rome",
        next_report=datetime(2026, 3, 27, 6, 0, tzinfo=UTC),
        next_query=now + timedelta(hours=1),
    )
    await conn.commit()
    sched = DbScheduler(
        engine, RecordingBus(), LeaderLock(redis, instance_id="a"), clock=lambda: now
    )
    sched.is_leader = True
    assert (await sched.tick())["reports"] == 1
    async with engine.connect() as c:
        nxt = (await c.execute(select(topics.c.next_report_at))).scalar_one()
    assert nxt == datetime(2026, 3, 31, 5, 0, tzinfo=UTC)


async def test_leadership_lost_stops_ticking(engine, redis, conn, owner):
    await seed_source(conn, "s1")
    await seed_topic(conn, owner, "t-1", source_ids=["s1"], next_report=NOW - timedelta(minutes=1))
    await conn.commit()
    sched, bus = make(engine, redis)
    sched.is_leader = False
    assert await sched.tick() == {
        "source_jobs": 0,
        "query_jobs": 0,
        "reports": 0,
        "profile_sweeps": 0,
    }
    assert bus.published == []

    holder: list[DbScheduler] = []

    class LosingBus(RecordingBus):
        async def publish(self, stream, event):
            holder[0].is_leader = False  # leadership lost while the first step publishes
            return await super().publish(stream, event)

    sched2, bus2 = make(engine, redis, LosingBus())
    holder.append(sched2)
    counts = await sched2.tick()
    assert counts == {"source_jobs": 1, "query_jobs": 0, "reports": 0, "profile_sweeps": 0}
    assert bus2.of(streams.REPORT_REQUESTS) == []


# --------------------------------------------------------------------------- profiling sweep


async def seed_profiling(conn, owner, tid, updated_at):
    await tr.insert_topic(
        conn,
        tr.TopicRow(
            id=tid,
            owner_id=owner,
            subject="stuck subject",
            status="profiling",
            report_every="1d",
            fetch_every_s=1800,
            created_at=updated_at,
            updated_at=updated_at,
        ),
    )


async def topic(engine, tid):
    async with engine.connect() as c:
        return await tr.get_topic(c, tid, owner_id=None)


async def test_profiling_sweep_republishes_then_errors(engine, redis, conn, owner):
    await seed_profiling(conn, owner, "t-stuck", NOW - timedelta(minutes=16))
    await conn.commit()
    sched, bus = make(engine, redis)
    t = NOW
    for n in range(1, MAX_PROFILE_SWEEPS + 1):
        sched.clock = lambda t=t: t
        assert (await sched.tick())["profile_sweeps"] == 1
        reqs = bus.of(streams.PROFILE_REQUESTS)
        assert isinstance(reqs[-1], ProfileRequest)
        assert (reqs[-1].topic_id, reqs[-1].reason, reqs[-1].attempt) == (
            "t-stuck",
            "regenerate",
            n,
        )
        assert (await topic(engine, "t-stuck")).updated_at == t
        # not due again before another 15 minutes
        assert (await sched.tick())["profile_sweeps"] == 0
        t += timedelta(minutes=16)
    sched.clock = lambda: t
    assert (await sched.tick())["profile_sweeps"] == 0  # given up: no 4th request
    assert len(bus.of(streams.PROFILE_REQUESTS)) == MAX_PROFILE_SWEEPS
    stuck = await topic(engine, "t-stuck")
    assert stuck.status == "error" and "profiling_stalled" in stuck.status_reason
    async with engine.connect() as c:
        runs = (
            await c.execute(
                select(topic_runs.c.kind, topic_runs.c.status)
                .where(topic_runs.c.topic_id == "t-stuck")
                .order_by(topic_runs.c.started_at)
            )
        ).all()
    assert [tuple(r) for r in runs] == [("profile_sweep", "requested")] * 3 + [("profile", "error")]


async def test_recent_profiling_topic_not_swept(engine, redis, conn, owner):
    await seed_profiling(conn, owner, "t-fresh", NOW - timedelta(minutes=5))
    await conn.commit()
    sched, bus = make(engine, redis)
    assert (await sched.tick())["profile_sweeps"] == 0
    assert bus.of(streams.PROFILE_REQUESTS) == []


async def test_profiling_sweep_count_resets_after_a_profiler_run(engine, redis, conn, owner):
    await seed_profiling(conn, owner, "t-1", NOW - timedelta(hours=1))
    for i in range(MAX_PROFILE_SWEEPS):  # old sweeps from before the last profiler run
        await tr.add_topic_run(
            conn, "t-1", "profile_sweep", NOW - timedelta(hours=3, minutes=i), None, "requested", {}
        )
    await tr.add_topic_run(conn, "t-1", "profile", NOW - timedelta(hours=2), None, "ok", {})
    await conn.commit()
    sched, bus = make(engine, redis)
    assert (await sched.tick())["profile_sweeps"] == 1
    assert bus.of(streams.PROFILE_REQUESTS)[0].attempt == 1


async def test_profiling_sweep_publish_failure_rolls_back(engine, redis, conn, owner):
    await seed_profiling(conn, owner, "t-1", NOW - timedelta(hours=1))
    await conn.commit()
    sched, bus = make(engine, redis, RecordingBus(fail_on=streams.PROFILE_REQUESTS))
    assert (await sched.tick())["profile_sweeps"] == 0
    assert (await topic(engine, "t-1")).updated_at == NOW - timedelta(hours=1)  # rolled back
    bus.fail_on = None
    assert (await sched.tick())["profile_sweeps"] == 1
    assert bus.of(streams.PROFILE_REQUESTS)[0].attempt == 1  # the failed sweep was not counted
