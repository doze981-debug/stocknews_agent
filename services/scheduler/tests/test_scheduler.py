import asyncio
from datetime import UTC
from pathlib import Path

import fakeredis
import pytest
from newsagent.contracts.events import FetchJob
from newsagent.contracts.streams import JOBS
from newsagent.scheduler.service import LeaderLock, Scheduler

KNOWN = {"rss", "gdelt", "finnhub"}

YAML = """
tenants:
  - id: me
    alert_channels: []
    digest: { cron: "0 7 * * *", tz: Europe/Rome, channels: [] }
topics:
  - id: fed-rates
    tenant: me
    description: d
    queries: [q]
    languages: [en]
    schedule: "*/15 * * * *"
    alert_threshold: 0.8
    alerts_per_hour: 3
    digest_min_relevance: 0.5
    providers:
      rss: { feeds: ["https://example.com/feed.xml"] }
      gdelt: { timespan: "1h" }
      finnhub: { category: general }
"""


class FakeBus:
    def __init__(self) -> None:
        self.published: list[tuple[str, object]] = []

    async def publish(self, stream: str, event) -> str:
        self.published.append((stream, event))
        return "0-1"


@pytest.fixture
async def redis():
    r = fakeredis.FakeAsyncRedis(decode_responses=True)
    yield r
    await r.aclose()


@pytest.fixture
def topics_path(tmp_path: Path) -> Path:
    p = tmp_path / "topics.yaml"
    p.write_text(YAML)
    return p


def make(redis, path, instance_id="a", ttl_ms=30_000):
    bus = FakeBus()
    lock = LeaderLock(redis, instance_id=instance_id, ttl_ms=ttl_ms)
    return Scheduler(bus, lock, path, KNOWN), bus, lock


def test_build_jobs_topic_x_provider(redis, topics_path):
    sched, _, _ = make(redis, topics_path)
    jobs = sched.build_jobs(sched.config)
    assert jobs == [
        ("fed-rates", "finnhub", "*/15 * * * *"),
        ("fed-rates", "gdelt", "*/15 * * * *"),
        ("fed-rates", "rss", "*/15 * * * *"),
    ]


async def test_emit_only_when_leader(redis, topics_path):
    a, bus_a, _ = make(redis, topics_path, "a")
    b, bus_b, _ = make(redis, topics_path, "b")
    await a.renew_leadership()
    await b.renew_leadership()
    assert a.is_leader and not b.is_leader
    await a.emit("fed-rates", "rss")
    await b.emit("fed-rates", "rss")
    assert len(bus_a.published) == 1
    assert bus_b.published == []
    stream, job = bus_a.published[0]
    assert stream == JOBS
    assert isinstance(job, FetchJob)
    assert (job.topic_id, job.provider) == ("fed-rates", "rss")
    assert job.params == {"feeds": ["https://example.com/feed.xml"]}
    assert job.job_id and job.requested_at.tzinfo is not None
    assert job.requested_at.utcoffset() == UTC.utcoffset(None)


async def test_emit_binds_trace_id_around_publish_and_restores(redis, topics_path):
    from structlog.contextvars import bind_contextvars, get_contextvars

    class CtxBus(FakeBus):
        def __init__(self) -> None:
            super().__init__()
            self.ctx: list[dict] = []

        async def publish(self, stream, event):
            self.ctx.append(dict(get_contextvars()))
            return await super().publish(stream, event)

    bus = CtxBus()
    sched = Scheduler(bus, LeaderLock(redis, instance_id="a"), topics_path, KNOWN)
    await sched.renew_leadership()
    bind_contextvars(trace_id="outer")
    try:
        await sched.emit("fed-rates", "rss")
        (_, job) = bus.published[0]
        assert bus.ctx[0]["trace_id"] == job.job_id
        assert get_contextvars()["trace_id"] == "outer"
    finally:
        from structlog.contextvars import clear_contextvars

        clear_contextvars()


async def test_emit_removed_topic_skipped(redis, topics_path):
    a, bus, _ = make(redis, topics_path)
    await a.renew_leadership()
    await a.emit("gone", "rss")
    await a.emit("fed-rates", "nope")
    assert bus.published == []


async def test_lock_failover(redis):
    la = LeaderLock(redis, instance_id="a", ttl_ms=100)
    lb = LeaderLock(redis, instance_id="b", ttl_ms=100)
    assert await la.acquire_or_renew() is True
    assert await lb.acquire_or_renew() is False
    assert await la.acquire_or_renew() is True  # renew keeps ownership
    await asyncio.sleep(0.2)  # leader stops renewing; key expires
    assert await lb.acquire_or_renew() is True
    assert await la.acquire_or_renew() is False


async def test_release_only_own_lock(redis):
    la = LeaderLock(redis, instance_id="a")
    lb = LeaderLock(redis, instance_id="b")
    await la.acquire_or_renew()
    await lb.release()
    assert await redis.get("scheduler:leader") == "a"
    await la.release()
    assert await redis.get("scheduler:leader") is None


def test_reload_bad_config_keeps_previous(redis, topics_path):
    sched, _, _ = make(redis, topics_path)
    before = sched.build_jobs(sched.config)
    topics_path.write_text(YAML.replace("gdelt:", "bogus:"))
    assert sched.reload() is False
    assert sched.build_jobs(sched.config) == before
    topics_path.write_text("topics: [: not yaml")
    assert sched.reload() is False
    topics_path.unlink()
    assert sched.reload() is False
    assert sched.build_jobs(sched.config) == before


def test_invalid_initial_config_raises(redis, tmp_path):
    p = tmp_path / "t.yaml"
    p.write_text(YAML.replace("gdelt:", "bogus:"))
    with pytest.raises(ValueError):
        make(redis, p)


def test_reload_good_config_applies(redis, topics_path):
    sched, _, _ = make(redis, topics_path)
    topics_path.write_text(
        YAML.replace('"*/15 * * * *"', '"0 * * * *"').replace(
            '      gdelt: { timespan: "1h" }\n', ""
        )
    )
    assert sched.reload() is True
    assert sched.build_jobs(sched.config) == [
        ("fed-rates", "finnhub", "0 * * * *"),
        ("fed-rates", "rss", "0 * * * *"),
    ]


async def test_reload_reschedules_running_jobs(redis, topics_path):
    sched, _, _ = make(redis, topics_path)
    await sched.start()
    try:
        assert {j.id for j in sched.scheduler.get_jobs()} == {
            "fed-rates:rss",
            "fed-rates:gdelt",
            "fed-rates:finnhub",
        }
        topics_path.write_text(YAML.replace('      gdelt: { timespan: "1h" }\n', ""))
        assert sched.reload() is True
        assert {j.id for j in sched.scheduler.get_jobs()} == {"fed-rates:rss", "fed-rates:finnhub"}
        assert str(sched.scheduler.get_jobs()[0].trigger.timezone) == "UTC"
    finally:
        await sched.shutdown()
