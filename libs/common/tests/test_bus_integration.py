import asyncio
import json
from datetime import UTC, datetime

import pytest
from newsagent.common.logging import bind_context, clear_context, configure_logging
from newsagent.common.metrics import CONSUMER_LAG, MESSAGES_PROCESSED
from newsagent.common.worker import process_once, run_consumer
from newsagent.contracts import streams
from newsagent.contracts.bus import Message
from newsagent.contracts.events import FetchJob, RawArticle

pytestmark = pytest.mark.integration

STREAM, GROUP, CONSUMER = streams.JOBS, "g", "c1"


def job(n: int = 1) -> FetchJob:
    return FetchJob(
        job_id=f"j{n}",
        topic_id="t",
        provider="rss",
        params={},
        requested_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


async def pending(redis, stream=STREAM, group=GROUP) -> int:
    return (await redis.xpending(stream, group))["pending"]


async def test_publish_read_ack(bus, redis):
    await bus.ensure_group(STREAM, GROUP)
    await bus.ensure_group(STREAM, GROUP)  # idempotent (BUSYGROUP ignored)
    mid = await bus.publish(STREAM, job())
    msgs = await bus.read(STREAM, GROUP, CONSUMER, block_ms=100)
    assert [m.id for m in msgs] == [mid]
    assert msgs[0].attempts == 1
    assert msgs[0].payload["job_id"] == "j1"
    assert await pending(redis) == 1
    await bus.ack(STREAM, GROUP, mid)
    assert await bus.read(STREAM, GROUP, CONSUMER, block_ms=100) == []
    assert await pending(redis) == 0


async def test_process_once_ok_acks_and_counts(bus, redis):
    await bus.ensure_group(STREAM, GROUP)
    await bus.publish(STREAM, job())
    seen = []

    async def handler(p):
        seen.append(p["job_id"])

    before = MESSAGES_PROCESSED.labels(STREAM, "ok")._value.get()
    assert await process_once(bus, STREAM, GROUP, CONSUMER, handler, block_ms=100) == 1
    assert seen == ["j1"]
    assert await pending(redis) == 0
    assert MESSAGES_PROCESSED.labels(STREAM, "ok")._value.get() == before + 1


async def test_failed_handler_stays_pending_then_reclaimed(bus, redis):
    await bus.ensure_group(STREAM, GROUP)
    await bus.publish(STREAM, job())
    attempts = []

    async def failing(p):
        raise RuntimeError("boom")

    assert await process_once(bus, STREAM, GROUP, CONSUMER, failing, block_ms=100) == 1
    assert await pending(redis) == 1

    async def record(p):
        attempts.append(1)
        raise RuntimeError("boom")

    # reclaim=True processes reclaimed messages and records attempts
    msgs_before = await bus.reclaim(STREAM, GROUP, CONSUMER, min_idle_ms=0)
    assert [m.attempts for m in msgs_before] == [2]
    assert (
        await process_once(bus, STREAM, GROUP, CONSUMER, record, min_idle_ms=0, reclaim=True) == 1
    )
    assert attempts == [1]
    assert await pending(redis) == 1


async def test_dlq_after_max_attempts(bus, redis):
    await bus.ensure_group(STREAM, GROUP)
    src_id = await bus.publish(STREAM, job())
    calls = 0

    async def failing(p):
        nonlocal calls
        calls += 1
        raise RuntimeError("always")

    await process_once(bus, STREAM, GROUP, CONSUMER, failing, block_ms=100)  # delivery 1
    for _ in range(4):  # deliveries 2..5
        await process_once(
            bus, STREAM, GROUP, CONSUMER, failing, min_idle_ms=0, reclaim=True, max_attempts=5
        )
    assert calls == 5
    assert await pending(redis) == 1
    # 6th round: attempts == 6 > 5 -> DLQ without calling the handler
    n = await process_once(
        bus, STREAM, GROUP, CONSUMER, failing, min_idle_ms=0, reclaim=True, max_attempts=5
    )
    assert n == 1
    assert calls == 5
    assert await pending(redis) == 0
    entries = await redis.xrange(streams.DLQ)
    assert len(entries) == 1
    dl = json.loads(entries[0][1]["data"])
    assert dl["stream"] == STREAM
    assert dl["message_id"] == src_id
    assert dl["attempts"] == 6
    assert dl["payload"]["job_id"] == "j1"
    assert "always" in dl["error"] or dl["error"]


async def test_poison_payload_goes_to_dlq_immediately(bus, redis):
    await bus.ensure_group(STREAM, GROUP)
    await bus.publish(STREAM, job())  # valid JSON, wrong shape for RawArticle
    await redis.xadd(STREAM, {"data": "not json {"})
    calls = 0

    async def handler(p):
        nonlocal calls
        calls += 1
        RawArticle.model_validate(p)

    n = await process_once(bus, STREAM, GROUP, CONSUMER, handler, block_ms=100)
    assert n == 2
    assert calls == 1  # the non-JSON one never reaches the handler
    assert await pending(redis) == 0
    entries = await redis.xrange(streams.DLQ)
    assert len(entries) == 2
    payloads = [json.loads(e[1]["data"])["payload"] for e in entries]
    assert {"raw": "not json {"} in payloads
    assert any(p.get("job_id") == "j1" for p in payloads)
    assert all(json.loads(e[1]["data"])["attempts"] == 1 for e in entries)


async def test_reclaim_skips_deleted_entries(bus, redis):
    await bus.ensure_group(STREAM, GROUP)
    mid = await bus.publish(STREAM, job())
    await bus.read(STREAM, GROUP, CONSUMER, block_ms=100)
    await redis.xdel(STREAM, mid)
    assert await bus.reclaim(STREAM, GROUP, CONSUMER, min_idle_ms=0) == []
    assert await pending(redis) == 0


async def test_graceful_stop(bus, redis):
    await bus.ensure_group(STREAM, GROUP)
    await bus.publish(STREAM, job())
    stop = asyncio.Event()
    started = asyncio.Event()
    done = []

    async def slow(p):
        started.set()
        await asyncio.sleep(0.3)
        done.append(p["job_id"])

    task = asyncio.create_task(run_consumer(bus, STREAM, GROUP, CONSUMER, slow, stop=stop))
    await asyncio.wait_for(started.wait(), 5)
    stop.set()
    await asyncio.wait_for(task, 5)
    assert done == ["j1"]
    assert await pending(redis) == 0


async def test_run_consumer_sets_lag_and_reaps(bus, redis):
    await bus.ensure_group(STREAM, GROUP)
    await bus.publish(STREAM, job())
    stop = asyncio.Event()
    calls = 0

    async def flaky(p):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("first fails")
        stop.set()

    await asyncio.wait_for(
        run_consumer(
            bus, STREAM, GROUP, CONSUMER, flaky, stop=stop, reclaim_every_s=0.05, min_idle_ms=0
        ),
        10,
    )
    assert calls == 2
    assert await pending(redis) == 0
    assert CONSUMER_LAG.labels(STREAM, GROUP)._value.get() == 0


async def test_run_consumer_recovers_from_deleted_group(bus, redis):
    await bus.ensure_group(STREAM, GROUP)
    stop = asyncio.Event()
    seen: list[str] = []

    async def handler(p):
        seen.append(p["job_id"])

    task = asyncio.create_task(run_consumer(bus, STREAM, GROUP, CONSUMER, handler, stop=stop))
    await bus.publish(STREAM, job(1))
    for _ in range(100):
        if seen:
            break
        await asyncio.sleep(0.05)
    assert seen == ["j1"]

    await redis.delete(STREAM)  # drops the stream and its consumer group
    await asyncio.sleep(0.3)
    await bus.publish(STREAM, job(2))
    for _ in range(200):
        if "j2" in seen:
            break
        await asyncio.sleep(0.05)
    stop.set()
    await asyncio.wait_for(task, 5)
    assert "j2" in seen


async def test_lag(bus):
    await bus.ensure_group(STREAM, GROUP)
    for i in range(3):
        await bus.publish(STREAM, job(i))
    assert await bus.lag(STREAM, GROUP) == 3


async def test_trace_id_propagated(bus, redis, capsys):
    configure_logging("test")
    await bus.ensure_group(STREAM, GROUP)
    bind_context(trace_id="trace-abc")
    mid = await bus.publish(STREAM, job())
    clear_context()
    assert (await redis.xrange(STREAM, mid, mid))[0][1]["trace_id"] == "trace-abc"

    from structlog.contextvars import get_contextvars

    seen = {}

    async def handler(p):
        seen.update(get_contextvars())

    await process_once(bus, STREAM, GROUP, CONSUMER, handler, block_ms=100)
    assert seen["trace_id"] == "trace-abc"
    assert "trace_id" not in get_contextvars()  # cleared afterwards
    assert get_contextvars().get("service") == "test"  # service kept
    # publish without trace context adds no field
    mid2 = await bus.publish(STREAM, job(2))
    assert "trace_id" not in (await redis.xrange(STREAM, mid2, mid2))[0][1]


def test_message_defaults():
    assert Message("1-0", {}, 1).trace_id is None


async def test_signal_handler_sets_stop():
    import os
    import signal

    from newsagent.common.worker import install_signal_handlers

    if os.name == "nt":
        pytest.skip("Windows cannot deliver SIGTERM through os.kill to a Python handler")

    stop = asyncio.Event()
    install_signal_handlers(stop)
    os.kill(os.getpid(), signal.SIGTERM)
    await asyncio.wait_for(stop.wait(), 2)
    loop = asyncio.get_running_loop()
    loop.remove_signal_handler(signal.SIGTERM)
    loop.remove_signal_handler(signal.SIGINT)
