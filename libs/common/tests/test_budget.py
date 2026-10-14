from datetime import UTC, datetime

import fakeredis
import pytest
from newsagent.common.budget import LlmBudget
from structlog.testing import capture_logs

DAY1 = datetime(2026, 10, 10, 23, 0, tzinfo=UTC)


@pytest.fixture
async def redis():
    r = fakeredis.FakeAsyncRedis(decode_responses=True)
    yield r
    await r.aclose()


async def test_budget_allows_and_blocks(redis):
    b = LlmBudget(redis, 1.0, clock=lambda: DAY1)
    assert await b.allows("normal") is True
    await b.add(1.0)
    assert await b.spent() == pytest.approx(1.0)
    assert await b.allows("normal") is False
    assert await b.allows("high") is True
    assert await redis.ttl("llm_cost:2026-10-10") > 0


async def test_budget_warning_once(redis):
    b = LlmBudget(redis, 1.0, clock=lambda: DAY1)
    with capture_logs() as logs:
        await b.add(0.5)
        await b.add(0.4)  # 0.9 -> crosses 80%
        await b.add(0.05)
    warns = [entry for entry in logs if entry["event"] == "budget_warning"]
    assert len(warns) == 1


async def test_budget_key_rolls_over_at_utc_midnight(redis):
    now = [DAY1]
    b = LlmBudget(redis, 1.0, clock=lambda: now[0])
    await b.add(1.0)
    now[0] = datetime(2026, 10, 11, 0, 1, tzinfo=UTC)
    assert await b.spent() == 0.0
    assert await b.allows("normal") is True


async def test_scoped_budget_is_separate_from_global(redis):
    glob = LlmBudget(redis, 1.0, clock=lambda: DAY1)
    user = LlmBudget(redis, 0.5, clock=lambda: DAY1, scope="u1")
    await user.add(0.5)
    assert await redis.get("llm_cost:u1:2026-10-10") is not None
    assert await redis.ttl("llm_cost:u1:2026-10-10") > 0
    assert await user.allows("normal") is False
    assert await glob.spent() == 0.0
    assert await glob.allows("normal") is True


async def test_scoped_budget_warning_independent(redis):
    glob = LlmBudget(redis, 1.0, clock=lambda: DAY1)
    user = LlmBudget(redis, 1.0, clock=lambda: DAY1, scope="u1")
    with capture_logs() as logs:
        await user.add(0.9)
        await glob.add(0.9)
    warns = [e for e in logs if e["event"] == "budget_warning"]
    assert [w["scope"] for w in warns] == ["u1", "all"]


def test_scope_rejects_colon(redis):
    with pytest.raises(ValueError):
        LlmBudget(redis, 1.0, scope="a:b")
