import json
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import httpx
import pytest
from newsagent.common.budget import LlmBudget
from newsagent.common.db import topics_repo as tr
from newsagent.common.db.schema import topic_runs, topic_sources, users
from newsagent.common.netguard import make_http_client
from newsagent.common.settings import Settings
from newsagent.contracts.events import ProfileRequest, TopicEvent
from newsagent.contracts.streams import PROFILE_REQUESTS, TOPICS
from newsagent.contracts.topics import SourceSpec, TopicProfile
from newsagent.plugins.provider import ProviderItem
from newsagent.profiler.service import RETRY_DELAY_S, RETRY_KEY, Profiler
from sqlalchemy import select

pytestmark = pytest.mark.integration

NOW = datetime(2026, 10, 14, 12, 0, tzinfo=UTC)
TID = "ecb-policy-1a2b"

RSS = b"""<?xml version="1.0"?><rss version="2.0"><channel><title>Feed</title>
<item><title>ECB holds rates</title><link>https://newfeed.example.com/a</link></item>
</channel></rss>"""


def llm_profile(**kw) -> str:
    base = {
        "description": "ECB monetary policy decisions",
        "languages": ["en"],
        "queries": {"en": ["ECB rates", "ECB monetary policy", "Lagarde speech"]},
        "keywords_must_any": ["ECB", "rates", "inflation", "Lagarde", "eurozone"],
        "entities": ["European Central Bank"],
        "domains": ["macro"],
        "source_ids": ["ecb-press", "invented-source"],
        "proposed_feeds": ["https://newfeed.example.com/rss"],
        "search_providers": ["google_news"],
        "trusted_domains": ["ecb.europa.eu"],
    }
    base.update(kw)
    return json.dumps(TopicProfile(**base).model_dump(mode="json"))


class FakeProvider:
    name = "rss"

    def __init__(self, items):
        self.items = items

    async def fetch(self, topic, params, http):
        return list(self.items)


def news(n: int) -> list[ProviderItem]:
    return [
        ProviderItem(
            url=f"https://press.example.com/{i}",
            title=f"ECB rates move {i}",
            published_at=NOW - timedelta(hours=i),
        )
        for i in range(n)
    ]


def transport() -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "newfeed.example.com":
            return httpx.Response(200, content=RSS)
        return httpx.Response(404)

    return httpx.MockTransport(handler)


def make(engine, redis, bus, llm, clock=lambda: NOW) -> Profiler:
    async def call(prompt: str):
        return await llm(prompt) if callable(llm) else llm

    return Profiler(
        engine,
        bus,
        redis,
        make_http_client(Settings(), transport=transport()),
        call,
        {"rss": FakeProvider(news(5))},
        clock=clock,
        settings=Settings(llm_daily_budget_usd=2.0),
    )


async def setup(conn, status="profiling", owner=None, report_every="1d"):
    if owner is None:
        owner = (await tr.create_user(conn, f"{uuid4().hex[:6]}@x.io")).id
    await tr.upsert_source(
        conn,
        SourceSpec(
            id="ecb-press",
            name="ECB press",
            domain="ecb.europa.eu",
            family="institution",
            authority="official",
            access="rss",
            provider="rss",
            config={"feeds": ["https://www.ecb.europa.eu/rss/press.html"]},
            languages=["en"],
            tags=["macro"],
            min_interval_s=1800,
        ),
        "seed",
    )
    await tr.insert_topic(
        conn,
        tr.TopicRow(
            id=TID,
            owner_id=owner,
            subject="ECB monetary policy",
            status=status,
            report_every=report_every,
            report_tz="UTC",
            fetch_every_s=3600,
            created_at=NOW - timedelta(minutes=1),
            updated_at=NOW - timedelta(minutes=1),
        ),
    )
    await conn.commit()
    return owner


def request(reason="create", attempt=0) -> dict:
    return ProfileRequest(
        topic_id=TID, reason=reason, requested_at=NOW, attempt=attempt
    ).model_dump(mode="json")


async def topic_events(redis) -> list[TopicEvent]:
    out = []
    for _, fields in await redis.xrange(TOPICS):
        out.append(TopicEvent.model_validate_json(fields["data"]))
    return out


async def test_handle_create_activates_and_publishes(engine, redis, bus, conn):
    owner = await setup(conn)
    prof = make(engine, redis, bus, llm_profile())
    await prof.handle(request())

    topic = await tr.get_topic(conn, TID, owner_id=owner)
    assert topic.status == "active"
    assert topic.active_profile_version == 1
    assert topic.next_query_fetch_at == NOW
    assert topic.next_report_at == NOW + timedelta(days=1)

    active = await tr.get_active_profile(conn, TID)
    assert active.created_by == "profiler"
    assert active.profile.source_ids == ["ecb-press"]
    v = active.validation
    assert any("invented-source" in n for n in v["notes"])
    summary = v["summary"]
    assert summary["queries"] == {"en": ["ECB rates", "ECB monetary policy", "Lagarde speech"]}
    assert summary["feeds_rejected"] == []
    assert len(summary["feeds_accepted"]) == 1
    assert summary["est_items_day"] >= 5
    assert "est_llm_cost_day" in summary
    assert {s["id"] for s in summary["sources"]} >= {"ecb-press"}
    fams = {s["id"]: (s["family"], s["authority"]) for s in summary["sources"]}
    assert fams["ecb-press"] == ("institution", "official")

    new_src = [s for s in await tr.list_sources(conn) if s.created_by == "profiler"]
    assert len(new_src) == 1
    assert new_src[0].authority == "press" and new_src[0].status == "active"
    linked = {
        r.source_id
        for r in (await conn.execute(select(topic_sources).where(topic_sources.c.topic_id == TID)))
    }
    assert linked == {"ecb-press", new_src[0].id}

    runs = (await conn.execute(select(topic_runs).where(topic_runs.c.topic_id == TID))).all()
    assert [(r.kind, r.status) for r in runs] == [("profile", "ok")]

    events = await topic_events(redis)
    assert [(e.op, e.version, e.owner_id) for e in events] == [("profile_activated", 1, str(owner))]
    assert await redis.zcard(RETRY_KEY) == 0


async def test_llm_down_uses_fallback_and_schedules_retry(engine, redis, bus, conn):
    owner = await setup(conn)
    prof = make(engine, redis, bus, None)
    await prof.handle(request())

    topic = await tr.get_topic(conn, TID, owner_id=owner)
    assert topic.status == "active"
    active = await tr.get_active_profile(conn, TID)
    assert active.created_by == "fallback"
    assert active.profile.search_providers == ["google_news"]
    assert [e.op for e in await topic_events(redis)] == ["profile_activated"]

    queued = await redis.zrange(RETRY_KEY, 0, -1, withscores=True)
    assert len(queued) == 1
    member, score = queued[0]
    req = ProfileRequest.model_validate_json(member)
    assert (req.topic_id, req.reason, req.attempt) == (TID, "regenerate", 1)
    assert score == (NOW + timedelta(seconds=RETRY_DELAY_S)).timestamp()

    # nothing is due yet
    assert await prof.drain_retries() == 0
    assert await redis.xlen(PROFILE_REQUESTS) == 0
    later = make(engine, redis, bus, None, clock=lambda: NOW + timedelta(minutes=31))
    assert await later.drain_retries() == 1
    assert await redis.zcard(RETRY_KEY) == 0
    [(_, fields)] = await redis.xrange(PROFILE_REQUESTS)
    assert ProfileRequest.model_validate_json(fields["data"]).attempt == 1


async def test_retry_success_replaces_fallback(engine, redis, bus, conn):
    await setup(conn)
    await make(engine, redis, bus, None).handle(request())
    await make(engine, redis, bus, llm_profile()).handle(request("regenerate", attempt=1))
    active = await tr.get_active_profile(conn, TID)
    assert (active.version, active.created_by) == (2, "profiler")
    assert await redis.zcard(RETRY_KEY) == 1  # only the first fallback scheduled a retry


async def test_retry_stops_after_3_attempts(engine, redis, bus, conn):
    await setup(conn)
    prof = make(engine, redis, bus, None)
    await prof.handle(request())
    await prof.handle(request("regenerate", attempt=1))
    await prof.handle(request("regenerate", attempt=2))
    attempts = sorted(
        ProfileRequest.model_validate_json(m).attempt for m in await redis.zrange(RETRY_KEY, 0, -1)
    )
    assert attempts == [1, 2, 3]
    await redis.delete(RETRY_KEY)
    await prof.handle(request("regenerate", attempt=3))
    assert await redis.zcard(RETRY_KEY) == 0
    # a failed regenerate does not pile up fallback versions on a fallback-active topic
    active = await tr.get_active_profile(conn, TID)
    assert (active.version, active.created_by) == (1, "fallback")


async def test_failed_regenerate_keeps_llm_profile(engine, redis, bus, conn):
    await setup(conn)
    await make(engine, redis, bus, llm_profile()).handle(request())
    await make(engine, redis, bus, None).handle(request("regenerate"))
    active = await tr.get_active_profile(conn, TID)
    assert (active.version, active.created_by) == (1, "profiler")


async def test_user_budget_exhausted_uses_fallback(engine, redis, bus, conn):
    owner = await setup(conn)
    await LlmBudget(redis, 2.0, clock=lambda: NOW, scope=str(owner)).add(5.0)
    calls: list[str] = []

    async def llm(prompt):
        calls.append(prompt)
        return llm_profile()

    await make(engine, redis, bus, llm).handle(request())
    assert calls == []
    assert (await tr.get_active_profile(conn, TID)).created_by == "fallback"


async def test_deleted_topic_is_not_profiled(engine, redis, bus, conn):
    owner = await setup(conn, status="deleted")
    calls: list[str] = []

    async def llm(prompt):
        calls.append(prompt)
        return llm_profile()

    await make(engine, redis, bus, llm).handle(request())
    assert calls == []
    topic = await tr.get_topic(conn, TID, owner_id=owner)
    assert (topic.status, topic.active_profile_version) == ("deleted", None)
    assert await topic_events(redis) == []


async def test_topic_deleted_while_profiling_is_not_resurrected(engine, redis, bus, conn):
    owner = await setup(conn)

    async def llm(prompt):
        async with engine.begin() as c:  # user deletes the topic while the LLM is thinking
            await tr.update_topic(c, TID, status="deleted")
        return llm_profile()

    await make(engine, redis, bus, llm).handle(request())
    topic = await tr.get_topic(conn, TID, owner_id=owner)
    assert topic.status == "deleted"
    assert topic.active_profile_version is None
    assert topic.next_query_fetch_at is None
    assert await topic_events(redis) == []
    profiles = await conn.execute(
        select(tr.topic_profiles.c.version).where(tr.topic_profiles.c.topic_id == TID)
    )
    assert [r.version for r in profiles] == [1]  # saved, not activated


async def test_paused_topic_keeps_status(engine, redis, bus, conn):
    owner = await setup(conn, status="paused")
    await make(engine, redis, bus, llm_profile()).handle(request("regenerate"))
    topic = await tr.get_topic(conn, TID, owner_id=owner)
    assert topic.status == "paused"
    assert topic.next_query_fetch_at is None


async def test_missing_owner_marks_topic_error(engine, redis, bus, conn):
    await setup(conn, owner=uuid4())
    await make(engine, redis, bus, llm_profile()).handle(request())
    topic = await tr.get_topic(conn, TID, owner_id=None)
    assert topic.status == "error"
    runs = (await conn.execute(select(topic_runs).where(topic_runs.c.topic_id == TID))).all()
    assert [(r.kind, r.status) for r in runs] == [("profile", "error")]
    assert "owner" in runs[0].stats["error"]


async def test_unknown_topic_is_acked_silently(engine, redis, bus, conn):
    # older than the API-commit race window, or not a create: ack and log, never raise
    old = make(engine, redis, bus, llm_profile(), clock=lambda: NOW + timedelta(seconds=121))
    old.create_recheck_delay_s = 0
    await old.handle(request())
    fresh = make(engine, redis, bus, llm_profile())
    fresh.create_recheck_delay_s = 0
    await fresh.handle(request("regenerate"))


async def test_create_racing_api_commit_is_retried(engine, redis, bus, conn):
    """The API publishes before committing: the first delivery may not see the topic yet."""
    from newsagent.profiler.service import TopicNotVisibleYet

    prof = make(engine, redis, bus, llm_profile(), clock=lambda: NOW + timedelta(seconds=1))
    prof.create_recheck_delay_s = 0
    with pytest.raises(TopicNotVisibleYet):
        await prof.handle(request())  # not acked by the worker -> redelivered later
    owner = await setup(conn)  # the API transaction commits
    await prof.handle(request())
    topic = await tr.get_topic(conn, TID, owner_id=owner)
    assert topic.status == "active" and topic.active_profile_version == 1


async def test_create_recheck_sees_row_committed_during_wait(engine, redis, bus, conn):
    prof = make(engine, redis, bus, llm_profile())

    async def commit_during_wait(_delay):
        await setup(conn)

    prof._sleep = commit_during_wait
    await prof.handle(request())
    assert (await tr.get_topic(conn, TID, owner_id=None)).status == "active"


async def test_regenerate_on_active_topic_keeps_report_schedule(engine, redis, bus, conn):
    owner = await setup(conn)
    await make(engine, redis, bus, llm_profile()).handle(request())
    later = NOW + timedelta(hours=3)
    await make(engine, redis, bus, llm_profile(), clock=lambda: later).handle(request("regenerate"))
    topic = await tr.get_topic(conn, TID, owner_id=owner)
    assert topic.active_profile_version == 2
    assert topic.next_report_at == NOW + timedelta(days=1)
    assert topic.next_query_fetch_at == later


async def test_malformed_request_raises_validation_error(engine, redis, bus):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        await make(engine, redis, bus, None).handle({"topic_id": TID})


async def test_dry_run_crash_does_not_block_activation(engine, redis, bus, conn):
    owner = await setup(conn)
    prof = make(engine, redis, bus, llm_profile())

    async def boom(*a, **kw):
        raise RuntimeError("estimator bug")

    prof.dry_run = boom
    await prof.handle(request())
    assert (await tr.get_topic(conn, TID, owner_id=owner)).status == "active"
    active = await tr.get_active_profile(conn, TID)
    assert active.validation["summary"]["warnings"] == ["dry_run_failed"]


async def test_fallback_never_overwrites_profile_activated_concurrently(engine, redis, bus, conn):
    owner = await setup(conn)
    manual = TopicProfile.model_validate_json(llm_profile(source_ids=["ecb-press"]))

    async def llm(prompt):  # a manual profile is activated while the LLM call fails
        async with engine.begin() as c:
            v = await tr.insert_profile(c, TID, manual, manual.description, None, "user", {})
            await tr.activate_profile(c, TID, v, ["ecb-press"])
            await tr.update_topic(c, TID, status="active")

    await make(engine, redis, bus, llm).handle(request())
    active = await tr.get_active_profile(conn, TID)
    assert (active.version, active.created_by) == (1, "user")
    versions = await conn.execute(
        select(tr.topic_profiles.c.version).where(tr.topic_profiles.c.topic_id == TID)
    )
    assert [r.version for r in versions] == [1]
    runs = (await conn.execute(select(topic_runs).where(topic_runs.c.topic_id == TID))).all()
    assert [r.status for r in runs] == ["kept_previous"]
    assert await topic_events(redis) == []
    assert await redis.zcard(RETRY_KEY) == 1
    assert (await tr.get_topic(conn, TID, owner_id=owner)).status == "active"


async def _activate_manual(engine) -> int:
    manual = TopicProfile.model_validate_json(llm_profile(description="Curated by the user"))
    async with engine.begin() as c:
        v = await tr.insert_profile(c, TID, manual, manual.description, None, "user", {})
        await tr.activate_profile(c, TID, v, ["ecb-press"])
        await tr.update_topic(c, TID, status="active")
    return v


async def test_retry_after_manual_put_keeps_manual_profile(engine, redis, bus, conn):
    await setup(conn)
    await make(engine, redis, bus, None).handle(request())  # LLM down -> fallback v1 + retry
    assert (await tr.get_active_profile(conn, TID)).created_by == "fallback"
    manual_v = await _activate_manual(engine)  # the user PUTs a curated profile (v2)

    # the LLM is back when the queued retry runs: it must not replace the manual profile
    await make(engine, redis, bus, llm_profile()).handle(request("regenerate", attempt=1))
    active = await tr.get_active_profile(conn, TID)
    assert (active.version, active.created_by) == (manual_v, "user")
    runs = (await conn.execute(select(topic_runs).where(topic_runs.c.topic_id == TID))).all()
    assert runs[-1].status == "skipped_manual" and runs[-1].kind == "profile"
    assert [e.version for e in await topic_events(redis)] == [1]  # only the fallback's event


async def test_retry_superseded_while_building_is_not_saved(engine, redis, bus, conn):
    await setup(conn)
    await make(engine, redis, bus, None).handle(request())  # fallback v1

    async def llm(prompt):  # the manual PUT commits while the retry calls the LLM
        await _activate_manual(engine)
        return llm_profile()

    await make(engine, redis, bus, llm).handle(request("regenerate", attempt=1))
    active = await tr.get_active_profile(conn, TID)
    assert (active.version, active.created_by) == (2, "user")
    versions = await conn.execute(
        select(tr.topic_profiles.c.version).where(tr.topic_profiles.c.topic_id == TID)
    )
    assert sorted(r.version for r in versions) == [1, 2]
    runs = (await conn.execute(select(topic_runs).where(topic_runs.c.topic_id == TID))).all()
    assert runs[-1].status == "skipped_manual"


async def test_retry_on_profiling_topic_runs(engine, redis, bus, conn):
    """A swept request (attempt > 0) for a topic still in profiling is never skipped."""
    await setup(conn)
    await make(engine, redis, bus, llm_profile()).handle(request("regenerate", attempt=2))
    active = await tr.get_active_profile(conn, TID)
    assert (active.version, active.created_by) == (1, "profiler")


async def test_regenerate_on_error_topic_respects_capacity(engine, redis, bus, conn):
    owner = await setup(conn, status="error")
    await conn.execute(users.update().where(users.c.id == owner).values(max_active_topics=1))
    await tr.insert_topic(
        conn,
        tr.TopicRow(
            id="other-topic",
            owner_id=owner,
            subject="other",
            status="active",
            report_every="1d",
            report_tz="UTC",
            fetch_every_s=3600,
            created_at=NOW,
            updated_at=NOW,
        ),
    )
    await conn.commit()
    await make(engine, redis, bus, llm_profile()).handle(request("regenerate"))
    topic = await tr.get_topic(conn, TID, owner_id=owner)
    assert topic.status == "error" and topic.status_reason == "active topic limit reached"
    assert topic.active_profile_version == 1  # saved and pointed at, not activated
    runs = (await conn.execute(select(topic_runs).where(topic_runs.c.topic_id == TID))).all()
    assert runs[-1].status == "saved_over_capacity"
    assert await topic_events(redis) == []

    await tr.update_topic(conn, "other-topic", status="paused")
    await conn.commit()
    await make(engine, redis, bus, llm_profile()).handle(request("regenerate"))
    topic = await tr.get_topic(conn, TID, owner_id=owner)
    assert topic.status == "active" and topic.status_reason is None
