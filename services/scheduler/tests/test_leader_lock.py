import asyncio

import fakeredis
import pytest
from newsagent.scheduler.service import LeaderLock


@pytest.fixture
async def fake_redis():
    r = fakeredis.FakeAsyncRedis(decode_responses=True)
    yield r
    await r.aclose()


async def test_lock_failover(fake_redis):
    la = LeaderLock(fake_redis, instance_id="a", ttl_ms=100)
    lb = LeaderLock(fake_redis, instance_id="b", ttl_ms=100)
    assert await la.acquire_or_renew() is True
    assert await lb.acquire_or_renew() is False
    assert await la.acquire_or_renew() is True  # renew keeps ownership
    await asyncio.sleep(0.2)  # leader stops renewing; key expires
    assert await lb.acquire_or_renew() is True
    assert await la.acquire_or_renew() is False


async def test_release_only_own_lock(fake_redis):
    la = LeaderLock(fake_redis, instance_id="a")
    lb = LeaderLock(fake_redis, instance_id="b")
    await la.acquire_or_renew()
    await lb.release()
    assert await fake_redis.get("scheduler:leader") == "a"
    await la.release()
    assert await fake_redis.get("scheduler:leader") is None
