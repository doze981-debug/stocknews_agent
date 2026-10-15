import fakeredis.aioredis
import pytest
from newsagent.common.circuit import KEY_TTL_S, CircuitBreaker
from newsagent.common.metrics import CIRCUIT_OPEN


class Clock:
    def __init__(self, t: float = 1000.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


@pytest.fixture
def redis():
    return fakeredis.aioredis.FakeRedis(decode_responses=True)


async def test_breaker_opens_after_5_and_closes_after_cooldown(redis):
    clock = Clock()
    cb = CircuitBreaker(redis, "p1", threshold=5, cooldown_s=600, clock=clock)
    for _ in range(4):
        await cb.record_failure()
        assert not await cb.is_open()
    await cb.record_failure()
    assert await cb.is_open()
    assert CIRCUIT_OPEN.labels(provider="p1")._value.get() == 1
    clock.t += 599
    assert await cb.is_open()
    clock.t += 2
    assert not await cb.is_open()
    assert CIRCUIT_OPEN.labels(provider="p1")._value.get() == 0
    assert await redis.get("cb:p1:fails") is None  # counter reset on opening


async def test_breaker_success_resets_counter(redis):
    cb = CircuitBreaker(redis, "p2", threshold=5, cooldown_s=600, clock=Clock())
    for _ in range(4):
        await cb.record_failure()
    await cb.record_success()
    for _ in range(4):
        await cb.record_failure()
    assert not await cb.is_open()
    await cb.record_failure()
    assert await cb.is_open()


async def test_breaker_keys_expire_and_ttl_refreshed_on_write(redis):
    assert KEY_TTL_S == 7 * 86400
    cb = CircuitBreaker(redis, "p-ttl", threshold=3, cooldown_s=600, clock=Clock())
    await cb.record_failure()
    assert 0 < await redis.ttl("cb:p-ttl:fails") <= KEY_TTL_S
    await redis.expire("cb:p-ttl:fails", 10)
    await cb.record_failure()  # a write refreshes the TTL
    assert await redis.ttl("cb:p-ttl:fails") > 10
    await cb.record_failure()  # opens
    assert 0 < await redis.ttl("cb:p-ttl:open_until") <= KEY_TTL_S
    assert await cb.is_open()
