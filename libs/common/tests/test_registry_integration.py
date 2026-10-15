import asyncio
from datetime import UTC, datetime

import pytest
from newsagent.common.db import topics_repo as tr
from newsagent.common.registry import (
    TopicRegistry,
    channel_name,
    channels_changed_event,
    publish_topic_event,
)
from newsagent.contracts.bus import RedisStreamsBus
from newsagent.contracts.config import DEFAULT_PROVIDER_LIMITS
from newsagent.contracts.events import TopicEvent
from newsagent.contracts.topics import SourceSpec, TopicProfile

pytestmark = pytest.mark.integration

T = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def profile(**kw) -> TopicProfile:
    base = {
        "description": "about alpha",
        "languages": ["en", "it"],
        "queries": {
            "en": ["alpha beta", "gamma delta", "epsilon zeta"],
            "it": ["alfa beta", "gamma delta", "zeta eta"],
        },
        "keywords_must_any": ["alpha", "beta", "gamma", "delta", "epsilon"],
        "entities": ["ACME"],
        "domains": ["d1.example"],
        "trusted_domains": ["t1.example"],
        "search_providers": ["google_news", "gdelt", "finnhub", "scholar_query"],
    }
    base.update(kw)
    return TopicProfile(**base)


def make_registry(engine, redis, **kw) -> TopicRegistry:
    return TopicRegistry(
        engine,
        redis,
        provider_limits=dict(DEFAULT_PROVIDER_LIMITS),
        reload_every_s=kw.pop("r", 300),
        **kw,
    )


async def seed_topic(conn, owner, tid="t-1abc", status="active", prof=None, source_ids=()):
    await tr.insert_topic(
        conn,
        tr.TopicRow(
            id=tid,
            owner_id=owner,
            subject="subject text",
            status=status,
            report_every="1d",
            fetch_every_s=7200,
            alert_threshold=0.9,
            report_min_relevance=0.7,
            created_at=T,
            updated_at=T,
        ),
    )
    v = await tr.insert_profile(conn, tid, prof or profile(), "about alpha", None, "test", {})
    await tr.activate_profile(conn, tid, v, list(source_ids))
    return v


async def wait_for(cond, timeout=2.0):
    end = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < end:
        if cond():
            return True
        await asyncio.sleep(0.05)
    return cond()


def event(tid, owner, op="updated", version=None) -> TopicEvent:
    return TopicEvent(topic_id=tid, owner_id=str(owner), op=op, version=version, at=T)


async def test_current_reflects_db_active_topics(engine, redis, conn):
    user = await tr.create_user(conn, "a@x.io")
    await seed_topic(conn, user.id)
    await conn.commit()
    reg = make_registry(engine, redis)
    await reg.start()
    try:
        cfg = reg.current()
        t = cfg.topic("t-1abc")
        assert t.tenant == str(user.id)
        assert t.queries == ["alpha beta", "gamma delta", "epsilon zeta", "alfa beta", "zeta eta"]
        assert t.languages == ["en", "it"]
        assert t.entities == ["ACME"]
        assert t.priority == "normal" and t.alerts_per_hour == 5
        assert t.alert_threshold == pytest.approx(0.9)
        assert t.digest_min_relevance == pytest.approx(0.7)
        assert t.description == "about alpha"
        assert t.providers == {
            "rss": {"google_news": True, "feeds": []},
            "gdelt": {"timespan": "2h"},
            "finnhub": {"company_news": True},
            "scholar": {"mode": "query"},
        }
        assert cfg.tenant(str(user.id)).digest is None
        assert cfg.provider_limits == DEFAULT_PROVIDER_LIMITS
        assert reg.owner_of("t-1abc") == str(user.id)
        assert reg.profile_version("t-1abc") == 1
        assert reg.owner_of("nope") is None and reg.profile_version("nope") is None
    finally:
        await reg.stop()


async def test_event_updates_other_instance(engine, redis, conn):
    user = await tr.create_user(conn, "a@x.io")
    await conn.commit()
    a, b = make_registry(engine, redis), make_registry(engine, redis)
    await a.start()
    await b.start()
    try:
        assert b.current().topics == []
        await seed_topic(conn, user.id)
        await conn.commit()
        await publish_topic_event(RedisStreamsBus(redis), event("t-1abc", user.id, "created", 1))
        assert await wait_for(lambda: len(b.current().topics) == 1)
        assert await wait_for(lambda: len(a.current().topics) == 1)
    finally:
        await a.stop()
        await b.stop()


async def test_paused_and_deleted_excluded(engine, redis, conn):
    user = await tr.create_user(conn, "a@x.io")
    await seed_topic(conn, user.id, "t-act")
    await seed_topic(conn, user.id, "t-pau", status="paused")
    await seed_topic(conn, user.id, "t-del", status="deleted")
    await conn.commit()
    reg = make_registry(engine, redis)
    await reg.start()
    try:
        assert [t.id for t in reg.current().topics] == ["t-act"]
        assert reg.profile_version("t-pau") is None
        await tr.update_topic(conn, "t-act", status="paused")
        await conn.commit()
        await reg.refresh()
        assert reg.current().topics == []
    finally:
        await reg.stop()


async def test_official_source_domain_trusted(engine, redis, conn):
    user = await tr.create_user(conn, "a@x.io")
    for sid, auth, dom in [("s-off", "official", "ecb.example"), ("s-press", "press", "p.example")]:
        await tr.upsert_source(
            conn,
            SourceSpec(
                id=sid,
                name=sid,
                domain=dom,
                family="press",
                authority=auth,
                access="rss",
                provider="rss",
                min_interval_s=900,
            ),
            "seed",
        )
    await seed_topic(conn, user.id, source_ids=["s-off", "s-press"])
    await conn.commit()
    reg = make_registry(engine, redis)
    await reg.start()
    try:
        trusted = reg.current().topic("t-1abc").trusted_domains
        assert trusted == ["t1.example", "d1.example", "ecb.example"]
        assert reg.authority_for_domain("ecb.example") == "official"
        assert reg.authority_for_domain("P.example") == "press"
        assert reg.authority_for_domain("unknown.example") is None
    finally:
        await reg.stop()


async def test_addressbook_live(engine, redis, conn):
    user = await tr.create_user(conn, "a@x.io")
    await seed_topic(conn, user.id)
    await conn.commit()
    reg = make_registry(engine, redis, static_addresses={"telegram": {"me": "123"}})
    await reg.start()
    try:
        book = reg.addresses("telegram")
        assert book["me"] == "123" and dict(book) == {"me": "123"}
        assert reg.current().tenant(str(user.id)).alert_channels == []
        await tr.add_channel(conn, user.id, "telegram", "999", verified=True)
        await tr.add_channel(conn, user.id, "telegram", "555", verified=False)
        await tr.add_channel(conn, user.id, "email", "a@x.io", verified=True)
        await conn.commit()
        await publish_topic_event(RedisStreamsBus(redis), event("t-1abc", user.id))
        name = channel_name(user.id, "telegram", "999")
        assert await wait_for(lambda: name in book)
        assert book[name] == "999" and book["me"] == "123" and len(book) == 2
        assert reg.addresses("email")[channel_name(user.id, "email", "a@x.io")] == "a@x.io"
        assert reg.current().tenant(str(user.id)).alert_channels == [
            f"email:{channel_name(user.id, 'email', 'a@x.io')}",
            f"telegram:{name}",
        ]
        with pytest.raises(ValueError):
            reg.addresses("sms")
    finally:
        await reg.stop()


async def test_periodic_reload_recovers_missed_event(engine, redis, conn):
    user = await tr.create_user(conn, "a@x.io")
    await conn.commit()
    reg = make_registry(engine, redis, r=1)
    await reg.start()
    try:
        assert reg.current().topics == []
        await seed_topic(conn, user.id)
        await conn.commit()  # no event published
        assert await wait_for(lambda: len(reg.current().topics) == 1, timeout=5.0)
    finally:
        await reg.stop()


async def test_listener_survives_bad_event_and_stop_is_clean(engine, redis, conn):
    user = await tr.create_user(conn, "a@x.io")
    await conn.commit()
    reg = make_registry(engine, redis)
    await reg.start()
    await redis.xadd("news.topics", {"data": "not json"})
    await seed_topic(conn, user.id)
    await conn.commit()
    await publish_topic_event(RedisStreamsBus(redis), event("t-1abc", user.id))
    assert await wait_for(lambda: len(reg.current().topics) == 1)
    await reg.stop()
    assert reg._tasks == []
    await reg.stop()


async def test_channel_names_stable_when_channels_change(engine, redis, conn):
    user = await tr.create_user(conn, "a@x.io")
    await seed_topic(conn, user.id)
    await tr.add_channel(conn, user.id, "telegram", "500", verified=True)
    await conn.commit()
    reg = make_registry(engine, redis)
    await reg.refresh()
    before = dict(reg.addresses("telegram"))
    await tr.add_channel(conn, user.id, "telegram", "100", verified=True)  # sorts earlier
    await conn.commit()
    await reg.refresh()
    after = dict(reg.addresses("telegram"))
    assert before.items() <= after.items() and len(after) == 2


async def test_name_collision_never_cross_routes(engine, redis, conn, monkeypatch):
    from newsagent.common import registry as registry_mod

    u1 = await tr.create_user(conn, "a@x.io")
    u2 = await tr.create_user(conn, "b@x.io")
    await seed_topic(conn, u1.id, "t-1")
    await seed_topic(conn, u2.id, "t-2")
    await tr.add_channel(conn, u1.id, "telegram", "111", verified=True)
    await tr.add_channel(conn, u2.id, "telegram", "222", verified=True)
    await conn.commit()
    monkeypatch.setattr(registry_mod, "channel_name", lambda *_: "ucollide")
    reg = make_registry(engine, redis)
    await reg.refresh()
    first = min(u1.id, u2.id, key=str)  # rows are ordered by user_id
    kept = "111" if first == u1.id else "222"
    assert dict(reg.addresses("telegram")) == {"ucollide": kept}
    chans = [t.alert_channels for t in reg.current().tenants]
    assert sorted(map(len, chans)) == [0, 1]


async def test_authority_from_whole_catalog_highest_tier(engine, redis, conn):
    for sid, auth, dom in [
        ("c1", "press", "multi.example"),
        ("c2", "official", "multi.example"),
        ("c3", "research", "unlinked.example"),
    ]:
        await tr.upsert_source(
            conn,
            SourceSpec(
                id=sid,
                name=sid,
                domain=dom,
                family="press",
                authority=auth,
                access="rss",
                provider="rss",
                min_interval_s=900,
            ),
            "seed",
        )
    await conn.commit()
    reg = make_registry(engine, redis)
    await reg.refresh()
    assert reg.authority_for_domain("unlinked.example") == "research"
    assert reg.authority_for_domain("multi.example") == "official"


async def test_corrupt_profile_row_skipped(engine, redis, conn):
    from sqlalchemy import text

    user = await tr.create_user(conn, "a@x.io")
    await seed_topic(conn, user.id, "t-good")
    await seed_topic(conn, user.id, "t-bad")
    await conn.execute(
        text("update topic_profiles set profile = '{\"bogus\": 1}' where topic_id = 't-bad'")
    )
    await conn.commit()
    reg = make_registry(engine, redis)
    await reg.refresh()
    assert [t.id for t in reg.current().topics] == ["t-good"]
    assert reg.owner_of("t-bad") is None


async def test_alerts_enabled_and_owner_llm_budget(engine, redis, conn):
    from newsagent.common.db.schema import topics, users
    from sqlalchemy import update

    a = await tr.create_user(conn, "a@x.io")
    b = await tr.create_user(conn, "b@x.io")  # owns nothing
    await seed_topic(conn, a.id, "t-on")
    await seed_topic(conn, a.id, "t-off")
    await conn.execute(update(topics).where(topics.c.id == "t-on").values(alerts_enabled=True))
    await conn.execute(update(users).where(users.c.id == a.id).values(llm_daily_budget_usd=3.5))
    await conn.commit()
    reg = make_registry(engine, redis)
    await reg.start()
    try:
        assert reg.alerts_enabled("t-on") is True
        assert reg.alerts_enabled("t-off") is False
        assert reg.alerts_enabled("nope") is False
        assert reg.llm_budget_usd(str(a.id)) == pytest.approx(3.5)
        assert reg.llm_budget_usd(str(b.id)) is None
    finally:
        await reg.stop()


def test_registry_from_settings(tmp_path):
    from types import SimpleNamespace

    from newsagent.common.registry import registry_from_settings

    settings = SimpleNamespace(
        topics_path=tmp_path / "absent.yaml",
        telegram_chats={"me": "1"},
        email_recipients={"me": "me@x.io"},
    )
    reg = registry_from_settings(object(), object(), settings)
    assert reg.current().provider_limits == DEFAULT_PROVIDER_LIMITS
    assert dict(reg.addresses("telegram")) == {"me": "1"}
    assert dict(reg.addresses("email")) == {"me": "me@x.io"}


async def test_idle_listener_logs_no_errors(engine, redis_url, conn):
    """redis-py 8 defaults socket_timeout to 5 s: a 5 s XREAD BLOCK on an idle stream used to
    time out on the socket and log registry_listener_error every ~6 s. The block is now kept
    below the client's socket timeout (here 0.6 s -> several idle cycles in ~2 s)."""
    from redis.asyncio import Redis
    from structlog.testing import capture_logs

    client = Redis.from_url(redis_url, decode_responses=True, socket_timeout=0.6)
    reg = make_registry(engine, client)
    try:
        assert reg.listen_block_ms < 600
        with capture_logs() as logs:
            await reg.start()
            await asyncio.sleep(2.0)
            await reg.stop()
        assert not [e for e in logs if e["event"] == "registry_listener_error"], logs
    finally:
        await client.aclose()


async def test_listener_treats_read_timeout_as_idle(engine, redis, conn):
    """Safety net: a socket timeout during the blocking read means "no messages"."""
    from redis.exceptions import TimeoutError as RedisTimeoutError
    from structlog.testing import capture_logs

    reg = make_registry(engine, redis)
    calls = 0

    async def timing_out(*_a, **_k):
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.05)
        raise RedisTimeoutError("Timeout reading from 127.0.0.1:6379")

    reg._redis = type("R", (), {"xread": staticmethod(timing_out)})()
    with capture_logs() as logs:
        task = asyncio.create_task(reg._listen("0-0"))
        await asyncio.sleep(0.5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert calls >= 3  # retried immediately, no 1 s error back-off
    assert not [e for e in logs if e["event"] == "registry_listener_error"], logs


async def test_channels_changed_event_drops_deleted_channel(engine, redis, conn):
    user = await tr.create_user(conn, "a@x.io")
    await seed_topic(conn, user.id)
    await tr.add_channel(conn, user.id, "email", "a@x.io", verified=True)
    await conn.commit()
    reg = make_registry(engine, redis)  # periodic reload far away (300 s)
    await reg.start()
    try:
        book = reg.addresses("email")
        name = channel_name(user.id, "email", "a@x.io")
        assert book[name] == "a@x.io"
        assert await tr.delete_channel(conn, user.id, "email", "a@x.io")
        await conn.commit()
        await publish_topic_event(RedisStreamsBus(redis), channels_changed_event(user.id, T))
        assert await wait_for(lambda: name not in book)  # one event, no reload needed
        assert reg.current().tenant(str(user.id)).alert_channels == []
    finally:
        await reg.stop()
