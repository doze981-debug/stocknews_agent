import asyncio
from datetime import UTC, datetime

import pytest
from newsagent.common.db import topics_repo as tr
from newsagent.common.registry import TopicRegistry, publish_topic_event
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
        name = f"u{user.id.hex[:8]}1"
        assert await wait_for(lambda: name in book)
        assert book[name] == "999" and book["me"] == "123" and len(book) == 2
        assert reg.addresses("email")[name] == "a@x.io"
        assert reg.current().tenant(str(user.id)).alert_channels == [
            f"email:{name}",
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
        assert await wait_for(lambda: len(reg.current().topics) == 1, timeout=3.0)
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
