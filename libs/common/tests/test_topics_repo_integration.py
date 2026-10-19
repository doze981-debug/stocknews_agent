import asyncio
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from newsagent.common.db import repository as repo
from newsagent.common.db import topics_repo as tr
from newsagent.contracts.events import RawArticle
from newsagent.contracts.topics import SourceSpec, TopicProfile
from sqlalchemy import text

pytestmark = pytest.mark.integration

T = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def profile() -> TopicProfile:
    return TopicProfile(
        description="d",
        languages=["en"],
        queries={"en": ["alpha beta", "gamma delta", "epsilon zeta"]},
        keywords_must_any=["alpha", "beta", "gamma", "delta", "epsilon"],
    )


def topic_row(owner, tid="t-1abc", **kw) -> tr.TopicRow:
    base = {
        "id": tid,
        "owner_id": owner,
        "subject": "some subject",
        "status": "active",
        "report_every": "1d",
        "fetch_every_s": 3600,
        "created_at": T,
        "updated_at": T,
    }
    base.update(kw)
    return tr.TopicRow(**base)


def spec(sid="s1", access="rss", **kw) -> SourceSpec:
    return SourceSpec(
        id=sid,
        name=sid,
        domain="example.com",
        family="press",
        authority="press",
        access=access,
        provider="rss",
        min_interval_s=900,
        **kw,
    )


async def test_profile_versions_increment_and_activate(conn):
    user = await tr.create_user(conn, "a@example.com")
    await tr.insert_topic(conn, topic_row(user.id))
    await tr.upsert_source(conn, spec("s1"), "seed")
    v1 = await tr.insert_profile(conn, "t-1abc", profile(), "d1", None, "profiler", {"ok": True})
    v2 = await tr.insert_profile(conn, "t-1abc", profile(), "d2", "why", "user", {})
    assert (v1, v2) == (1, 2)
    assert await tr.get_active_profile(conn, "t-1abc") is None
    await tr.activate_profile(conn, "t-1abc", 2, ["s1"])
    active = await tr.get_active_profile(conn, "t-1abc")
    assert active is not None and active.version == 2 and active.description == "d2"
    assert active.profile == profile() and active.rationale == "why"
    t = await tr.get_topic(conn, "t-1abc", owner_id=None)
    assert t is not None and t.active_profile_version == 2
    n = (
        await conn.execute(
            text("SELECT count(*) FROM topic_sources WHERE topic_id='t-1abc' AND profile_version=2")
        )
    ).scalar_one()
    assert n == 1


async def test_get_topic_owner_isolation(conn):
    a = await tr.create_user(conn, "a@example.com")
    b = await tr.create_user(conn, "b@example.com")
    await tr.insert_topic(conn, topic_row(a.id))
    assert await tr.get_topic(conn, "t-1abc", owner_id=b.id) is None
    assert (await tr.get_topic(conn, "t-1abc", owner_id=a.id)).id == "t-1abc"
    assert (await tr.get_topic(conn, "t-1abc", owner_id=None)).id == "t-1abc"
    assert await tr.list_topics(conn, owner_id=b.id) == []
    assert len(await tr.list_topics(conn, owner_id=a.id, statuses={"active"})) == 1
    assert await tr.list_topics(conn, owner_id=a.id, statuses={"paused"}) == []
    assert await tr.update_topic(conn, "t-1abc", status="paused") is True
    assert await tr.update_topic(conn, "nope", status="paused") is False
    for bad in ({"id": "x"}, {"owner_id": b.id}, {"created_at": T}, {"bogus": 1}):
        with pytest.raises(ValueError):
            await tr.update_topic(conn, "t-1abc", **bad)
    t = await tr.get_topic(conn, "t-1abc", owner_id=a.id)
    assert t.status == "paused" and t.updated_at > T


async def fetch(conn, sid, at, status="error", n=0):
    """Record a fetch and return the resulting source status."""
    await tr.record_source_fetch(
        conn, sid, at, at + timedelta(seconds=1), status, n, "boom" if status == "error" else None
    )
    return (await tr.get_sources(conn, [sid]))[0].status


async def test_record_source_fetch_returns_transition(conn):
    await tr.upsert_source(conn, spec("tr"), "seed")
    now = datetime.now(UTC)
    results = []
    for i in range(5):
        results.append(
            await tr.record_source_fetch(
                conn, "tr", now + timedelta(seconds=i), now + timedelta(seconds=i), "error", 0, "x"
            )
        )
    assert results == [None, None, None, None, ("active", "degraded")]
    t = now + timedelta(minutes=1)
    assert await tr.record_source_fetch(conn, "tr", t, t, "ok", 3, None) == ("degraded", "active")
    assert await tr.record_source_fetch(conn, "tr", t, t, "ok", 3, None) is None


async def test_record_source_fetch_degraded_after_5_failures(conn):
    await tr.upsert_source(conn, spec("s1"), "seed")
    now = datetime.now(UTC)
    for i in range(4):
        assert await fetch(conn, "s1", now + timedelta(seconds=i)) == "active"
    assert await fetch(conn, "s1", now + timedelta(seconds=5)) == "degraded"
    row = (await tr.get_sources(conn, ["s1"]))[0]
    assert row.status == "degraded" and row.consecutive_failures == 5


async def test_scrape_source_degraded_after_24h_empty(conn):
    await tr.upsert_source(conn, spec("sc", access="scrape"), "seed")
    created = (await tr.get_sources(conn, ["sc"]))[0].created_at
    # never non-empty, but younger than 24h: stays active
    assert await fetch(conn, "sc", created + timedelta(hours=1), "ok", 0) == "active"
    # never non-empty and older than 24h: degraded
    assert await fetch(conn, "sc", created + timedelta(hours=25), "ok", 0) == "degraded"
    # non-scrape sources are not subject to the rule
    await tr.upsert_source(conn, spec("r"), "seed")
    created_r = (await tr.get_sources(conn, ["r"]))[0].created_at
    assert await fetch(conn, "r", created_r + timedelta(hours=30), "ok", 0) == "active"


async def test_scrape_degraded_relative_to_last_nonempty(conn):
    await tr.upsert_source(conn, spec("sc", access="scrape"), "seed")
    assert await fetch(conn, "sc", T, "ok", 3) == "active"
    assert await fetch(conn, "sc", T + timedelta(hours=23), "ok", 0) == "active"
    assert await fetch(conn, "sc", T + timedelta(hours=25), "ok", 0) == "degraded"


async def test_source_recovers_on_nonempty_success(conn):
    await tr.upsert_source(conn, spec("s1"), "seed")
    now = datetime.now(UTC)
    for i in range(5):
        await fetch(conn, "s1", now + timedelta(seconds=i))
    # empty success does not recover
    assert await fetch(conn, "s1", now + timedelta(seconds=10), "ok", 0) == "degraded"
    assert await fetch(conn, "s1", now + timedelta(seconds=20), "ok", 2) == "active"
    row = (await tr.get_sources(conn, ["s1"]))[0]
    assert row.consecutive_failures == 0 and row.last_nonempty_at is not None
    assert row.last_success_at is not None


async def test_disabled_source_stays_disabled(conn):
    await tr.upsert_source(conn, spec("s1", status="disabled"), "seed")
    assert await fetch(conn, "s1", T, "ok", 5) == "disabled"
    assert [s.id for s in await tr.list_sources(conn, {"disabled"})] == ["s1"]
    assert await tr.list_sources(conn, {"active"}) == []


async def test_report_idempotent_same_window(conn):
    user = await tr.create_user(conn, "a@example.com")
    await tr.insert_topic(conn, topic_row(user.id))
    await conn.execute(
        text(
            "INSERT INTO articles VALUES ('a1','https://e.com/1','e.com','rss','t',NULL,NULL,now(),'{}')"
        )
    )

    def report() -> tr.ReportRow:
        return tr.ReportRow(
            id=uuid4(),
            topic_id="t-1abc",
            owner_id=user.id,
            window_start=T - timedelta(days=1),
            window_end=T,
            status="sent",
            n_items=1,
            summary="s",
            content_md="md",
            content_html="<p>x</p>",
            created_at=T,
        )

    assert await tr.insert_report(conn, report(), [(1, "a1", 0.9, "main")]) is True
    assert await tr.insert_report(conn, report(), [(1, "a1", 0.9, "main")]) is False
    n = (await conn.execute(text("SELECT count(*) FROM report_items"))).scalar_one()
    assert n == 1
    reports = await tr.list_reports(conn, "t-1abc", 10)
    assert len(reports) == 1 and reports[0].window_end == T


async def test_feedback_upsert_last_vote_wins(conn):
    user = await tr.create_user(conn, "a@example.com")
    await tr.insert_topic(conn, topic_row(user.id))
    await tr.upsert_feedback(conn, user.id, "t-1abc", "a1", 1, "email")
    await tr.upsert_feedback(conn, user.id, "t-1abc", "a1", -1, "api")
    rows = (await conn.execute(text("SELECT vote, source FROM feedback"))).all()
    assert rows == [(-1, "api")]


async def test_users_keys_channels(conn):
    assert await tr.count_users(conn) == 0
    u = await tr.create_user(conn, "a@example.com", role="admin")
    assert u.role == "admin" and u.max_active_topics == 20 and u.llm_daily_budget_usd == 2.0
    assert await tr.count_users(conn) == 1
    await tr.add_api_key(conn, u.id, "abcd1234", "hash1")
    assert (await tr.get_user_by_key_hash(conn, "hash1")).id == u.id
    assert await tr.get_user_by_key_hash(conn, "nope") is None
    await conn.execute(text("UPDATE api_keys SET revoked_at = now()"))
    assert await tr.get_user_by_key_hash(conn, "hash1") is None
    await tr.add_channel(conn, u.id, "email", "a@example.com", True)
    await tr.add_channel(conn, u.id, "telegram", "42", False)
    assert sorted(await tr.list_channels(conn, u.id)) == [
        ("email", "a@example.com"),
        ("telegram", "42"),
    ]


async def test_topic_run(conn):
    user = await tr.create_user(conn, "a@example.com")
    await tr.insert_topic(conn, topic_row(user.id))
    await tr.add_topic_run(conn, "t-1abc", "report", T, T, "ok", {"n": 1})
    assert (await conn.execute(text("SELECT count(*) FROM topic_runs"))).scalar_one() == 1


async def test_insert_article_writes_profile_version(conn):
    r = RawArticle(
        article_id="a1",
        topic_ids=["t1", "t2"],
        provider="rss",
        source_domain="example.com",
        url="https://example.com/a1",
        title="x",
        summary=None,
        published_at=None,
        ingested_at=T,
        provider_payload={},
        profile_versions={"t1": 3},
    )
    await repo.insert_article(conn, r)
    rows = dict(
        (await conn.execute(text("SELECT topic_id, profile_version FROM article_topics"))).all()
    )
    assert rows == {"t1": 3, "t2": None}
    # conflicting link keeps the existing version, fills only when missing
    await repo.add_article_topic(conn, "a1", "t1", T, profile_version=9)
    await repo.add_article_topic(conn, "a1", "t2", T, profile_version=4)
    await repo.add_article_topic(conn, "a1", "t3", T)
    rows = dict(
        (await conn.execute(text("SELECT topic_id, profile_version FROM article_topics"))).all()
    )
    assert rows == {"t1": 3, "t2": 4, "t3": None}


async def test_migration_roundtrip(pg_url):
    from alembic import command
    from alembic.config import Config

    root = Path(__file__).resolve().parents[3]
    cfg = Config(str(root / "alembic.ini"))
    cfg.set_main_option("script_location", str(root / "migrations"))
    prev = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = pg_url

    def roundtrip() -> None:  # env.py calls asyncio.run: needs a thread without a running loop
        try:
            command.downgrade(cfg, "-1")
            command.upgrade(cfg, "head")
            command.check(cfg)
        finally:
            command.upgrade(cfg, "head")  # a failure must not leave the DB behind head

    try:
        await asyncio.to_thread(roundtrip)
    finally:
        if prev is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = prev


async def test_migration_0003_status_reason(pg_url):
    from alembic import command
    from alembic.config import Config
    from sqlalchemy.ext.asyncio import create_async_engine

    root = Path(__file__).resolve().parents[3]
    cfg = Config(str(root / "alembic.ini"))
    cfg.set_main_option("script_location", str(root / "migrations"))
    prev = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = pg_url

    async def columns() -> set[tuple[str, str]]:
        eng = create_async_engine(pg_url)
        try:
            async with eng.connect() as c:
                rows = await c.execute(
                    text(
                        "SELECT table_name, column_name FROM information_schema.columns "
                        "WHERE column_name = 'status_reason'"
                    )
                )
                return {tuple(r) for r in rows}
        finally:
            await eng.dispose()

    try:
        await asyncio.to_thread(command.downgrade, cfg, "0002")
        assert await columns() == set()
        await asyncio.to_thread(command.upgrade, cfg, "0003")
        assert await columns() == {("topics", "status_reason"), ("sources", "status_reason")}
    finally:
        await asyncio.to_thread(command.upgrade, cfg, "head")
        if prev is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = prev


async def test_migration_0003_truncates_long_descriptions(pg_url):
    """Profiles stored under 0002 (no cap) must be loadable after 0003 (cap 500)."""
    import json

    from alembic import command
    from alembic.config import Config
    from sqlalchemy.ext.asyncio import create_async_engine

    root = Path(__file__).resolve().parents[3]
    cfg = Config(str(root / "alembic.ini"))
    cfg.set_main_option("script_location", str(root / "migrations"))
    prev = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = pg_url
    long_desc = "x" * 2000
    body = profile().model_dump(mode="json")
    body["description"] = long_desc
    uid, tid = uuid4(), f"t-long-{uuid4().hex[:6]}"
    now = datetime.now(UTC)

    async def run(sql: str, **params):
        eng = create_async_engine(pg_url)
        try:
            async with eng.begin() as c:
                res = await c.execute(text(sql), params)
                return res.all() if res.returns_rows else None
        finally:
            await eng.dispose()

    try:
        await asyncio.to_thread(command.downgrade, cfg, "0002")
        await run(
            "INSERT INTO users (id, email, created_at) VALUES (:u, :e, :n)",
            u=uid,
            e=f"{uid}@example.com",
            n=now,
        )
        await run(
            "INSERT INTO topics (id, owner_id, subject, status, report_every, fetch_every_s,"
            " created_at, updated_at) VALUES (:t, :u, 'long', 'active', '1d', 3600, :n, :n)",
            t=tid,
            u=uid,
            n=now,
        )
        await run(
            "INSERT INTO topic_profiles (topic_id, version, profile, description, created_by,"
            " validation, created_at) VALUES (:t, 1, CAST(:p AS jsonb), :d, 'llm', '{}', :n)",
            t=tid,
            p=json.dumps(body),
            d=long_desc,
            n=now,
        )
        await asyncio.to_thread(command.upgrade, cfg, "0003")
        rows = await run(
            "SELECT description, profile FROM topic_profiles WHERE topic_id = :t", t=tid
        )
        desc, prof = rows[0]
        assert len(desc) == 500
        assert len(prof["description"]) == 500
        assert TopicProfile.model_validate(prof).description == "x" * 500
    finally:
        await asyncio.to_thread(command.upgrade, cfg, "head")
        await run("DELETE FROM topic_profiles WHERE topic_id = :t", t=tid)
        await run("DELETE FROM topics WHERE id = :t", t=tid)
        await run("DELETE FROM users WHERE id = :u", u=uid)
        if prev is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = prev


async def test_update_topic_clears_status_reason_off_error(conn):
    user = await tr.create_user(conn, "a@example.com")
    await tr.insert_topic(conn, topic_row(user.id))
    await tr.update_topic(conn, "t-1abc", status="error", status_reason="boom")
    assert (await tr.get_topic(conn, "t-1abc", owner_id=None)).status_reason == "boom"
    await tr.update_topic(conn, "t-1abc", status="active")
    assert (await tr.get_topic(conn, "t-1abc", owner_id=None)).status_reason is None


async def test_activate_profile_requires_existing_version(conn):
    user = await tr.create_user(conn, "a@example.com")
    await tr.insert_topic(conn, topic_row(user.id))
    with pytest.raises(LookupError):
        await tr.activate_profile(conn, "t-1abc", 7, [])
    t = await tr.get_topic(conn, "t-1abc", owner_id=None)
    assert t.active_profile_version is None


async def test_insert_profile_validation_json_safe(conn):
    from decimal import Decimal

    user = await tr.create_user(conn, "a@example.com")
    await tr.insert_topic(conn, topic_row(user.id))
    v = await tr.insert_profile(
        conn, "t-1abc", profile(), "d", None, "profiler", {"at": T, "cost": Decimal("0.5")}
    )
    await tr.activate_profile(conn, "t-1abc", v, [])
    p = await tr.get_active_profile(conn, "t-1abc")
    assert p.validation["cost"] == "0.5" and "2026" in p.validation["at"]


async def test_upsert_source_can_disable_but_keeps_health(conn):
    await tr.upsert_source(conn, spec("s1"), "seed")
    for i in range(5):
        await fetch(conn, "s1", T + timedelta(seconds=i))
    await tr.upsert_source(conn, spec("s1"), "seed")
    row = (await tr.get_sources(conn, ["s1"]))[0]
    assert row.status == "degraded" and row.consecutive_failures == 5
    await tr.upsert_source(conn, spec("s1", status="disabled"), "seed")
    assert (await tr.get_sources(conn, ["s1"]))[0].status == "disabled"


async def test_get_user_by_id(conn):
    user = await tr.create_user(conn, "byid@example.com")
    assert (await tr.get_user(conn, user.id)).email == "byid@example.com"
    assert await tr.get_user(conn, uuid4()) is None


async def test_lock_topic_filters_owner_and_blocks_concurrent_lock(engine, conn):
    user = await tr.create_user(conn, "lock@example.com")
    await tr.insert_topic(conn, topic_row(user.id))
    await conn.commit()
    assert await tr.lock_topic(conn, "t-1abc", owner_id=uuid4()) is None
    await conn.rollback()
    async with engine.begin() as c1:
        locked = await tr.lock_topic(c1, "t-1abc", owner_id=None)
        assert locked.status == "active"
        async with engine.connect() as c2:
            await c2.execute(text("SET lock_timeout = '200ms'"))
            with pytest.raises(Exception, match="lock"):
                await tr.lock_topic(c2, "t-1abc", owner_id=user.id)
