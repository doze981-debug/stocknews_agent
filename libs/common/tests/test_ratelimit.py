import fakeredis.aioredis
import pytest
from newsagent.common.ratelimit import TokenBucket


class Clock:
    def __init__(self, t: float = 1000.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


@pytest.fixture
def redis():
    return fakeredis.aioredis.FakeRedis(decode_responses=True)


async def test_bucket_allows_burst_then_waits(redis):
    clock = Clock()
    sleeps: list[float] = []

    async def sleep(s: float) -> None:
        sleeps.append(s)
        clock.t += s

    tb = TokenBucket(redis, "rl:a", rate_per_minute=60, burst=2, clock=clock, sleep=sleep)
    await tb.acquire()
    await tb.acquire()
    assert sleeps == []
    await tb.acquire()
    assert len(sleeps) == 1
    assert sleeps[0] == pytest.approx(1.0, abs=0.01)


async def test_bucket_timeout(redis):
    clock = Clock()

    async def sleep(s: float) -> None:
        clock.t += s

    tb = TokenBucket(redis, "rl:b", rate_per_minute=1, burst=1, clock=clock, sleep=sleep)
    await tb.acquire()
    with pytest.raises(TimeoutError):
        await tb.acquire(timeout_s=5)
