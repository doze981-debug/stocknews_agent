from datetime import UTC, datetime, timedelta

import httpx
import pytest
from newsagent.common.db import repository as repo
from newsagent.common.db import topics_repo as tr
from newsagent.common.registry import channel_name
from newsagent.contracts.config import TenantConfig, TopicConfig, TopicsConfig
from newsagent.contracts.events import AlertCandidate, SourceHealthEvent
from newsagent.sink_alert.service import AlertSink, OpsSink
from sqlalchemy import text

pytestmark = pytest.mark.integration

T = datetime(2026, 10, 10, 12, 30, tzinfo=UTC)


def make_config(alerts_per_hour=5, channels=("telegram:me", "email:me")) -> TopicsConfig:
    return TopicsConfig(
        tenants=[TenantConfig(id="ten", alert_channels=list(channels))],
        topics=[
            TopicConfig(
                id="t1",
                tenant="ten",
                description="d",
                queries=["q"],
                languages=["en"],
                schedule="*/15 * * * *",
                alert_threshold=0.85,
                alerts_per_hour=alerts_per_hour,
                digest_min_relevance=0.5,
            )
        ],
    )


def cand(aid="a1", cluster="c1") -> dict:
    return AlertCandidate(
        article_id=aid,
        topic_id="t1",
        tenant="ten",
        title="Big <news>",
        url="https://example.com/x",
        relevance=0.9123,
        cluster_id=cluster,
        enriched_at=T,
    ).model_dump(mode="json")


class FakeNotifier:
    def __init__(self, fail_on: str | None = None) -> None:
        self.sent: list[tuple[str, str, str, str | None]] = []
        self.fail_on = fail_on

    async def send(self, channel, subject, text, html=None):
        if channel == self.fail_on:
            raise RuntimeError("down")
        self.sent.append((channel, subject, text, html))


def sink(engine, redis, notifier, **kw) -> AlertSink:
    cfg = make_config(**kw)
    return AlertSink(engine, redis, lambda: cfg, notifier, clock=lambda: T)


async def test_alert_sent_and_recorded(engine, redis, conn):
    n = FakeNotifier()
    await sink(engine, redis, n).handle(cand())
    assert [s[0] for s in n.sent] == ["telegram:me", "email:me"]
    _ch, subject, text, _ = n.sent[0]
    assert text == "[t1] Big <news>\nrelevance 0.91\nhttps://example.com/x"
    assert subject == "Alert t1: Big <news>"
    assert await repo.was_delivered(conn, "alert", "a1", "ten")
    assert await redis.ttl("alert_cl:t1:c1") > 0
    assert await redis.ttl("alerts:t1:2026101012") > 0


async def test_duplicate_alert_not_resent(engine, redis, conn):
    n = FakeNotifier()
    s = sink(engine, redis, n)
    await s.handle(cand())
    await redis.flushdb()  # even without cooldown, the delivery row blocks resend
    await s.handle(cand())
    assert len(n.sent) == 2  # 2 channels, once


async def test_cluster_cooldown(engine, redis, conn):
    n = FakeNotifier()
    s = sink(engine, redis, n)
    await s.handle(cand("a1", "c1"))
    await s.handle(cand("a2", "c1"))  # same cluster
    assert len(n.sent) == 2
    await s.handle(cand("a3", "c2"))  # other cluster
    assert len(n.sent) == 4


async def test_rate_limit_per_hour(engine, redis, conn):
    n = FakeNotifier()
    s = sink(engine, redis, n, alerts_per_hour=2, channels=("telegram:me",))
    for i in range(3):
        await s.handle(cand(f"a{i}", f"c{i}"))
    assert len(n.sent) == 2
    assert not await repo.was_delivered(conn, "alert", "a2", "ten")


async def test_hour_bucket_rolls_over(engine, redis, conn):
    n = FakeNotifier()
    cfg = make_config(alerts_per_hour=1, channels=("telegram:me",))
    now = [T]
    s = AlertSink(engine, redis, lambda: cfg, n, clock=lambda: now[0])
    await s.handle(cand("a1", "c1"))
    await s.handle(cand("a2", "c2"))
    assert len(n.sent) == 1
    now[0] = T + timedelta(hours=1)
    await s.handle(cand("a3", "c3"))
    assert len(n.sent) == 2


async def test_send_failure_clears_cooldown_and_raises(engine, redis, conn):
    n = FakeNotifier(fail_on="email:me")
    s = sink(engine, redis, n)
    with pytest.raises(RuntimeError):
        await s.handle(cand())
    assert not await redis.exists("alert_cl:t1:c1")
    assert not await repo.was_delivered(conn, "alert", "a1", "ten")
    # redelivery succeeds once the channel recovers
    n.fail_on = None
    await s.handle(cand())
    assert await repo.was_delivered(conn, "alert", "a1", "ten")


async def test_rate_limited_skip_releases_cooldown(engine, redis, conn):
    n = FakeNotifier()
    cfg = make_config(alerts_per_hour=1, channels=("telegram:me",))
    now = [T]
    s = AlertSink(engine, redis, lambda: cfg, n, clock=lambda: now[0])
    await s.handle(cand("a1", "c1"))
    await s.handle(cand("a2", "c2"))  # rate limited
    assert len(n.sent) == 1
    assert not await redis.exists("alert_cl:t1:c2")
    now[0] = T + timedelta(hours=1)
    await s.handle(cand("a3", "c2"))  # same cluster, next hour bucket
    assert len(n.sent) == 2


async def test_partial_failure_retry_sends_only_failed_channel(engine, redis, conn):
    n = FakeNotifier(fail_on="email:me")
    s = sink(engine, redis, n)
    with pytest.raises(RuntimeError):
        await s.handle(cand())
    assert [c[0] for c in n.sent] == ["telegram:me"]
    n.fail_on = None
    await s.handle(cand())
    assert [c[0] for c in n.sent] == ["telegram:me", "email:me"]
    assert await repo.was_delivered(conn, "alert", "a1", "ten")


async def test_failed_send_returns_rate_budget(engine, redis, conn):
    n = FakeNotifier(fail_on="telegram:me")
    s = sink(engine, redis, n, alerts_per_hour=1, channels=("telegram:me",))
    with pytest.raises(RuntimeError):
        await s.handle(cand())
    assert int(await redis.get("alerts:t1:2026101012")) == 0
    n.fail_on = None
    await s.handle(cand())  # budget of 1 still available
    assert len(n.sent) == 1


@pytest.mark.parametrize("field,value", [("topic_id", "gone"), ("tenant", "gone")])
async def test_unknown_topic_or_tenant_acked_without_touching_redis(
    engine, redis, conn, field, value
):
    n = FakeNotifier()
    payload = cand() | {field: value}
    await sink(engine, redis, n).handle(payload)  # no raise: message is acked
    assert n.sent == []
    assert await redis.keys("alert_cl:*") == []
    assert await redis.keys("alerts:*") == []


async def test_config_is_read_live_and_alerts_enabled_gate(engine, redis, conn):
    n = FakeNotifier()
    holder = {"cfg": make_config(channels=("telegram:me",))}
    enabled = {"t1": False}
    s = AlertSink(
        engine,
        redis,
        lambda: holder["cfg"],
        n,
        clock=lambda: T,
        alerts_enabled=lambda tid: enabled.get(tid, False),
    )
    await s.handle(cand("a1", "c1"))  # alerts disabled for the topic: acked, nothing sent
    assert n.sent == []
    assert await redis.keys("alert*") == []

    enabled["t1"] = True
    holder["cfg"] = make_config(channels=("email:me",))  # registry swapped its snapshot
    await s.handle(cand("a2", "c2"))
    assert [c for c, *_ in n.sent] == ["email:me"]


async def test_notifier_reads_live_address_book():
    from newsagent.common.notify import TelegramNotifier

    book: dict[str, str] = {}
    sent = []

    def handler(request):
        sent.append(request.content)
        return httpx.Response(200, json={"ok": True})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        notifier = TelegramNotifier(http, "tok", book)
        book["me"] = "123"  # address appears after construction (registry refresh)
        await notifier.send("telegram:me", "s", "hello")
    assert len(sent) == 1 and b"123" in sent[0]


def ops_event(old="active", new="degraded", reason="boom", sid="s1") -> dict:
    return SourceHealthEvent(
        source_id=sid, old_status=old, new_status=new, reason=reason, at=T
    ).model_dump(mode="json")


async def ops_setup(engine, redis, conn):
    """An admin with a verified telegram channel and an unverified email, plus a plain user."""
    admin = await tr.create_user(conn, "admin@example.com", role="admin")
    user = await tr.create_user(conn, "user@example.com")
    await tr.add_channel(conn, admin.id, "telegram", "111", True)
    await tr.add_channel(conn, admin.id, "email", "admin@example.com", False)
    await tr.add_channel(conn, user.id, "telegram", "222", True)
    await conn.commit()
    book = {
        "telegram": {
            channel_name(admin.id, "telegram", "111"): "111",
            channel_name(user.id, "telegram", "222"): "222",
        },
        "email": {},
    }
    n = FakeNotifier()
    return OpsSink(engine, redis, n, lambda kind: book[kind]), n, admin


async def test_admin_notified(engine, redis, conn):
    s, n, admin = await ops_setup(engine, redis, conn)
    await s.handle(ops_event())
    assert [c for c, *_ in n.sent] == [f"telegram:{channel_name(admin.id, 'telegram', '111')}"]
    assert n.sent[0][2] == "[newsagent] fonte s1 active\u2192degraded: boom"
    assert 0 < await redis.ttl("ops:s1:degraded") <= 21600
    await s.handle(ops_event())  # same transition again: deduplicated
    assert len(n.sent) == 1


async def test_recovery_notified(engine, redis, conn):
    s, n, _ = await ops_setup(engine, redis, conn)
    await s.handle(ops_event())
    await s.handle(ops_event("degraded", "active", "recovered: fetch returned items"))
    assert len(n.sent) == 2
    assert (
        n.sent[1][2] == "[newsagent] fonte s1 degraded\u2192active: recovered: fetch returned items"
    )


async def test_ops_send_failure_releases_dedup(engine, redis, conn):
    s, n, admin = await ops_setup(engine, redis, conn)
    n.fail_on = f"telegram:{channel_name(admin.id, 'telegram', '111')}"
    with pytest.raises(RuntimeError):
        await s.handle(ops_event())
    assert not await redis.exists("ops:s1:degraded")
    n.fail_on = None
    await s.handle(ops_event())
    assert len(n.sent) == 1


async def test_ops_registry_lag_retries_but_no_admin_acks(engine, redis, conn):
    s, n, admin = await ops_setup(engine, redis, conn)
    lagging = OpsSink(engine, redis, n, lambda kind: {})  # snapshot has no names yet
    with pytest.raises(RuntimeError):
        await lagging.handle(ops_event())
    assert not await redis.exists("ops:s1:degraded") and not n.sent
    await s.handle(ops_event())  # redelivery after the snapshot caught up
    assert len(n.sent) == 1
    # no admin channel rows at all: warn and ack (no raise), key released
    await conn.execute(text("delete from user_channels where user_id = :u"), {"u": admin.id})
    await conn.commit()
    await s.handle(ops_event(sid="s2"))
    assert len(n.sent) == 1 and not await redis.exists("ops:s2:degraded")
