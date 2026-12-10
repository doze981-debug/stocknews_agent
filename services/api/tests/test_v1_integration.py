"""Integration tests for the authenticated /v1 API (real Redis + Postgres, ASGITransport)."""

import json
import re
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import httpx
import pytest
from newsagent.api.app import check_startup, create_app, slugify
from newsagent.common import auth
from newsagent.common.db import repository as repo
from newsagent.common.db import topics_repo as tr
from newsagent.common.db.schema import users
from newsagent.common.settings import Settings
from newsagent.contracts import streams
from newsagent.contracts.config import TopicsConfig
from newsagent.contracts.events import EnrichedArticle, RawArticle
from newsagent.contracts.topics import SourceSpec, TopicProfile
from sqlalchemy import text, update

pytestmark = pytest.mark.integration

NOW = datetime(2026, 3, 2, 9, 0, tzinfo=UTC)
SECRET = "f" * 32
LEGACY = "legacy-secret"
TRUNCATE = (
    "TRUNCATE articles, article_topics, clusters, enrichments, sink_deliveries, "
    "users, api_keys, user_channels, topics, topic_profiles, sources, "
    "topic_sources, source_fetches, topic_runs, reports, report_items, feedback"
)


class Clock:
    def __init__(self, now: datetime = NOW) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


@pytest.fixture
async def db(engine):
    async with engine.begin() as c:
        await c.execute(text(TRUNCATE))
    yield engine
    async with engine.begin() as c:
        await c.execute(text(TRUNCATE))


@pytest.fixture
def clock():
    return Clock()


def make_app(engine, bus, redis, clock, **settings):
    s = Settings(**{"api_key": LEGACY, "env": "dev", "feedback_secret": SECRET, **settings})
    empty = TopicsConfig(tenants=[], topics=[])
    return create_app(s, engine, bus, redis, lambda: empty, clock=clock)


@pytest.fixture
async def http(db, bus, redis, clock):
    app = make_app(db, bus, redis, clock)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        yield c


async def mkuser(engine, email, role="user", max_active=20):
    key = auth.generate_key()
    async with engine.begin() as c:
        u = await tr.create_user(c, email, role)
        await tr.add_api_key(c, u.id, auth.key_prefix(key), auth.hash_key(key))
        if max_active != 20:
            await c.execute(update(users).where(users.c.id == u.id).values(max_active_topics=2))
    return u, {"X-API-Key": key}


def profile(source_ids=(), **over) -> TopicProfile:
    data = {
        "description": "Spread BTP-Bund e BCE",
        "languages": ["it"],
        "queries": {"it": ["spread btp bund", "bce tassi", "rendimento btp"]},
        "keywords_must_any": ["spread", "btp", "bund", "rendimento", "obbligazioni"],
        "entities": [],
        "domains": ["macro"],
        "source_ids": list(source_ids),
        "proposed_feeds": [],
        "search_providers": ["google_news"],
        "trusted_domains": [],
    }
    data.update(over)
    return TopicProfile.model_validate(data)


async def mktopic(
    engine, owner, tid, status="active", report_every="1d", source_ids=(), **fields
) -> str:
    row = tr.TopicRow(
        id=tid,
        owner_id=owner.id,
        subject=f"subject of {tid}",
        status=status,
        report_every=report_every,
        fetch_every_s=3600,
        next_query_fetch_at=NOW + timedelta(minutes=40),
        next_report_at=NOW + timedelta(hours=20),
        created_at=NOW - timedelta(days=3),
        updated_at=NOW - timedelta(days=3),
        **fields,
    )
    async with engine.begin() as c:
        await tr.insert_topic(c, row)
        v = await tr.insert_profile(
            c, tid, profile(source_ids), "d", None, "import", {"summary": {"warnings": []}}
        )
        await tr.activate_profile(c, tid, v, list(source_ids))
    return tid


async def mksource(engine, sid="ecb-press"):
    spec = SourceSpec(
        id=sid,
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
    )
    async with engine.begin() as c:
        await tr.upsert_source(c, spec, created_by="seed")
    return sid


async def entries(redis, stream):
    return [json.loads(f["data"]) for _, f in await redis.xrange(stream)]


async def topic_row(engine, tid):
    async with engine.connect() as c:
        return await tr.get_topic(c, tid, owner_id=None)


# --------------------------------------------------------------------------- create


def test_slugify_handles_accents_and_length():
    assert slugify("Perché l'inflazione è così alta?") == "perche-l-inflazione-e-cosi-alta"
    assert slugify("  Spread BTP–Bund  ") == "spread-btp-bund"
    long = slugify("a" * 30 + " " + "b" * 30)
    assert len(long) <= 40 and not long.endswith("-")
    assert slugify("€€€ ???") == "topic"


async def test_create_topic_202_and_profile_request_published(http, db, redis):
    _, h = await mkuser(db, "a@x.io")
    r = await http.post(
        "/v1/topics",
        headers=h,
        json={"subject": "Perché lo spread BTP-Bund sale", "report_every": "1d"},
    )
    assert r.status_code == 202, r.text
    body = r.json()
    assert body["status"] == "profiling"
    assert re.fullmatch(r"perche-lo-spread-btp-bund-sale-[0-9a-f]{4}", body["id"])
    row = await topic_row(db, body["id"])
    assert row.status == "profiling" and row.fetch_every_s == 3600
    assert row.report_tz == "Europe/Rome" and row.subject == "Perché lo spread BTP-Bund sale"
    assert row.last_report_window_end is None
    reqs = await entries(redis, streams.PROFILE_REQUESTS)
    assert [(q["topic_id"], q["reason"]) for q in reqs] == [(body["id"], "create")]
    evs = await entries(redis, streams.TOPICS)
    assert [(e["topic_id"], e["op"]) for e in evs] == [(body["id"], "created")]

    # cron schedule accepted with a valid non-default tz and flags
    r = await http.post(
        "/v1/topics",
        headers=h,
        json={
            "subject": "Regolamentazione AI UE",
            "report_every": "cron:0 8 * * 1-5",
            "report_tz": "America/New_York",
            "alerts_enabled": True,
        },
    )
    assert r.status_code == 202
    row = await topic_row(db, r.json()["id"])
    assert row.report_tz == "America/New_York" and row.alerts_enabled is True


async def test_local_dashboard_access_uses_existing_admin_without_api_key(db, bus, redis, clock):
    async with db.begin() as conn:
        await tr.create_user(conn, "admin@local", role="admin")
    app = make_app(db, bus, redis, clock, local_dashboard_access=True)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        response = await client.get("/v1/topics")
    assert response.status_code == 200


async def test_create_slug_collision_retries(http, db, redis, monkeypatch):
    from newsagent.api import v1

    _, h = await mkuser(db, "a@x.io")
    suffixes = iter(["abcd", "abcd", "beef"])
    monkeypatch.setattr(v1, "_suffix", lambda: next(suffixes))
    payload = {"subject": "Same subject here", "report_every": "1d"}
    assert (await http.post("/v1/topics", headers=h, json=payload)).json()["id"].endswith("abcd")
    r = await http.post("/v1/topics", headers=h, json=payload)
    assert r.status_code == 202 and r.json()["id"] == "same-subject-here-beef"


async def test_create_validation_errors(http, db):
    _, h = await mkuser(db, "a@x.io")
    ok = {"subject": "Spread BTP-Bund", "report_every": "1d"}
    for bad in (
        {**ok, "report_every": "5m"},
        {**ok, "report_every": "8d"},
        {**ok, "report_every": "cron:* *"},
        {**ok, "report_tz": "Mars/Phobos"},
        {**ok, "report_tz": "../../etc/passwd"},
        {**ok, "subject": "abc"},
        {**ok, "subject": "   abc    "},
        {**ok, "subject": "x" * 501},
        {**ok, "unknown": 1},
    ):
        r = await http.post("/v1/topics", headers=h, json=bad)
        assert r.status_code == 422, bad
    assert (await http.post("/v1/topics", json=ok)).status_code == 401
    bad_key = {"X-API-Key": "nsa_nope"}
    assert (await http.post("/v1/topics", headers=bad_key, json=ok)).status_code == 401


async def test_limits_409_and_429(http, db, redis):
    _, h = await mkuser(db, "small@x.io", max_active=2)
    payload = {"subject": "Inflazione area euro", "report_every": "1d"}
    for _ in range(2):
        assert (await http.post("/v1/topics", headers=h, json=payload)).status_code == 202
    r = await http.post("/v1/topics", headers=h, json=payload)
    assert r.status_code == 409

    _, h2 = await mkuser(db, "busy@x.io")
    for _ in range(10):
        assert (await http.post("/v1/topics", headers=h2, json=payload)).status_code == 202
    r = await http.post("/v1/topics", headers=h2, json=payload)
    assert r.status_code == 429
    async with db.connect() as c:
        u2 = await tr.get_user_by_email(c, "busy@x.io")
        mine = await tr.list_topics(c, owner_id=u2.id)
    assert len(mine) == 10
    # regenerations share the same hourly counter
    r = await http.post(f"/v1/topics/{mine[0].id}/regenerate", headers=h2)
    assert r.status_code == 429
    key = f"rl:topics:{u2.id}:{NOW:%Y%m%d%H}"
    assert int(await redis.get(key)) >= 10 and await redis.ttl(key) > 0


# --------------------------------------------------------------------------- patch / pause


async def test_patch_frequency_recomputes_next_report_keeps_window(http, db, redis, clock):
    a, h = await mkuser(db, "a@x.io")
    window_end = NOW - timedelta(hours=4)
    tid = await mktopic(db, a, "btp-1234", last_report_window_end=window_end)
    clock.now = NOW + timedelta(minutes=7)

    r = await http.patch(f"/v1/topics/{tid}", headers=h, json={"report_every": "30m"})
    assert r.status_code == 200, r.text
    row = await topic_row(db, tid)
    assert row.report_every == "30m"
    assert row.fetch_every_s == 900
    assert row.next_report_at == clock.now + timedelta(minutes=30)
    assert row.next_query_fetch_at == clock.now
    assert row.last_report_window_end == window_end  # next window starts where the last ended
    assert row.status == "active"
    evs = await entries(redis, streams.TOPICS)
    assert [(e["topic_id"], e["op"]) for e in evs] == [(tid, "updated")]

    # cron in a timezone: next occurrence after now, evaluated in report_tz
    r = await http.patch(
        f"/v1/topics/{tid}",
        headers=h,
        json={"report_every": "cron:0 8 * * *", "report_tz": "Europe/Rome"},
    )
    assert r.status_code == 200
    row = await topic_row(db, tid)
    assert row.next_report_at == datetime(2026, 3, 3, 7, 0, tzinfo=UTC)  # 08:00 CET
    assert row.last_report_window_end == window_end

    # thresholds and flags only: schedule untouched
    before = row.next_report_at
    r = await http.patch(
        f"/v1/topics/{tid}",
        headers=h,
        json={"alert_threshold": 0.9, "report_min_relevance": 0.5, "send_empty_reports": True},
    )
    assert r.status_code == 200
    row = await topic_row(db, tid)
    assert (row.alert_threshold, row.report_min_relevance) == (pytest.approx(0.9), 0.5)
    assert row.send_empty_reports is True and row.next_report_at == before

    for bad in (
        {"report_every": "1m"},
        {"report_tz": "Nowhere/City"},
        {"status": "deleted"},
        {"alert_threshold": 1.5},
        {"report_every": None},
        {"owner_id": str(uuid4())},
    ):
        assert (await http.patch(f"/v1/topics/{tid}", headers=h, json=bad)).status_code == 422
    assert (await topic_row(db, tid)).last_report_window_end == window_end


async def test_pause_resume(http, db, redis, clock):
    a, h = await mkuser(db, "a@x.io")
    window_end = NOW - timedelta(hours=1)
    tid = await mktopic(db, a, "macro-0001", report_every="2h", last_report_window_end=window_end)

    r = await http.patch(f"/v1/topics/{tid}", headers=h, json={"status": "paused"})
    assert r.status_code == 200 and r.json()["status"] == "paused"
    assert (await topic_row(db, tid)).status == "paused"

    clock.now = NOW + timedelta(days=2)  # many report slots missed while paused
    r = await http.patch(f"/v1/topics/{tid}", headers=h, json={"status": "active"})
    assert r.status_code == 200
    row = await topic_row(db, tid)
    assert row.status == "active"
    assert row.next_report_at == clock.now + timedelta(hours=2)  # no burst of missed slots
    assert row.next_query_fetch_at == clock.now
    assert row.last_report_window_end == window_end  # first report resumes the window
    evs = await entries(redis, streams.TOPICS)
    assert [e["op"] for e in evs] == ["paused", "updated"]

    # resuming beyond max_active_topics -> 409
    async with db.begin() as c:
        await c.execute(update(users).where(users.c.id == a.id).values(max_active_topics=1))
    await http.patch(f"/v1/topics/{tid}", headers=h, json={"status": "paused"})
    await mktopic(db, a, "other-0002")
    r = await http.patch(f"/v1/topics/{tid}", headers=h, json={"status": "active"})
    assert r.status_code == 409
    assert (await topic_row(db, tid)).status == "paused"

    # deleted / error topics cannot be paused or resumed
    await mktopic(db, a, "broken-0003", status="error")
    r = await http.patch("/v1/topics/broken-0003", headers=h, json={"status": "active"})
    assert r.status_code == 409
    assert (await http.delete(f"/v1/topics/{tid}", headers=h)).status_code == 204
    assert (await topic_row(db, tid)).status == "deleted"
    r = await http.patch(f"/v1/topics/{tid}", headers=h, json={"status": "active"})
    assert r.status_code == 409
    assert (await entries(redis, streams.TOPICS))[-1]["op"] == "deleted"


# --------------------------------------------------------------------------- isolation


async def link_article(engine, aid, topic_ids, relevance):
    raw = RawArticle(
        article_id=aid,
        topic_ids=topic_ids,
        provider="rss",
        source_domain="ecb.europa.eu",
        url=f"https://ecb.europa.eu/{aid}",
        title=f"title {aid}",
        summary=None,
        published_at=NOW - timedelta(hours=2),
        ingested_at=NOW - timedelta(hours=2),
        provider_payload={},
    )
    enr = EnrichedArticle(
        raw=raw,
        cluster_id=f"c-{aid}",
        is_canonical=True,
        lang="en",
        body_text="b",
        entities=[],
        relevance=relevance,
        sentiment=0.0,
        enrichment_version="v1",
        enriched_at=NOW - timedelta(hours=1),
    )
    async with engine.begin() as c:
        await repo.insert_article(c, raw)
        await repo.insert_cluster(c, aid, enr.cluster_id, True, raw.ingested_at)
        await repo.insert_enrichment(c, enr)


async def mkreport(engine, topic_id, owner_id, article_id):
    rid = uuid4()
    row = tr.ReportRow(
        id=rid,
        topic_id=topic_id,
        owner_id=owner_id,
        window_start=NOW - timedelta(days=1),
        window_end=NOW - timedelta(minutes=15),
        status="pending",
        n_items=1,
        summary="s",
        content_md="# r",
        content_html="<h1>r</h1>",
        created_at=NOW,
    )
    async with engine.begin() as c:
        await tr.insert_report(c, row, [(1, article_id, 0.9, "official")])
    return rid


async def test_delete_topic_fails_its_pending_report(http, db, redis):
    a, h = await mkuser(db, "a@x.io")
    tid = await mktopic(db, a, "gone-0001")
    rid = await mkreport(db, tid, a.id, "art-1")
    assert (await http.delete(f"/v1/topics/{tid}", headers=h)).status_code == 204
    async with db.connect() as c:
        status = (
            await c.execute(text("SELECT status FROM reports WHERE id=:r"), {"r": rid})
        ).scalar_one()
        runs = (
            await c.execute(
                text("SELECT kind, status, stats FROM topic_runs WHERE topic_id=:t"), {"t": tid}
            )
        ).all()
    assert status == "failed"
    assert [(k, st, stats["error"], stats["report_id"]) for k, st, stats in runs] == [
        ("report", "failed", "topic_deleted", str(rid))
    ]


async def test_owner_isolation_and_shared_source(http, db, redis):
    a, ha = await mkuser(db, "a@x.io")
    b, hb = await mkuser(db, "b@x.io")
    _, hadm = await mkuser(db, "root@x.io", role="admin")
    src = await mksource(db)
    ta = await mktopic(db, a, "ta-0001", source_ids=[src])
    tb = await mktopic(db, b, "tb-0002", source_ids=[src])
    await link_article(db, "art1", [ta, tb], {ta: 0.9, tb: 0.8})
    rep_a = await mkreport(db, ta, a.id, "art1")
    rep_b = await mkreport(db, tb, b.id, "art1")

    assert [t["id"] for t in (await http.get("/v1/topics", headers=hb)).json()] == [tb]
    assert {t["id"] for t in (await http.get("/v1/topics", headers=hadm)).json()} == {ta, tb}

    for method, path, kw in (
        ("get", f"/v1/topics/{ta}", {}),
        ("patch", f"/v1/topics/{ta}", {"json": {"status": "paused"}}),
        ("put", f"/v1/topics/{ta}/profile", {"json": profile().model_dump(mode="json")}),
        ("post", f"/v1/topics/{ta}/regenerate", {}),
        ("post", f"/v1/topics/{ta}/report", {}),
        ("delete", f"/v1/topics/{ta}", {}),
        ("get", f"/v1/topics/{ta}/reports", {}),
        ("get", f"/v1/topics/{ta}/articles", {}),
        ("get", f"/v1/reports/{rep_a}", {}),
        ("post", "/v1/feedback", {"json": {"topic_id": ta, "article_id": "art1", "vote": 1}}),
    ):
        r = await getattr(http, method)(path, headers=hb, **kw)
        assert r.status_code == 404, (method, path, r.status_code)
    assert (await topic_row(db, ta)).status == "active"
    assert await redis.xlen(streams.PROFILE_REQUESTS) == 0
    assert await redis.xlen(streams.REPORT_REQUESTS) == 0

    # the shared article is linked to both topics, each user sees only their own link
    arts = (await http.get(f"/v1/topics/{tb}/articles", headers=hb)).json()
    assert [x["article_id"] for x in arts] == ["art1"]
    assert arts[0]["topic_ids"] == [tb] and arts[0]["relevance"] == {tb: 0.8}
    arts = (await http.get(f"/v1/topics/{ta}/articles", headers=ha)).json()
    assert arts[0]["topic_ids"] == [ta] and arts[0]["relevance"] == {ta: 0.9}
    arts = (await http.get(f"/v1/topics/{ta}/articles", headers=hadm)).json()
    assert sorted(arts[0]["topic_ids"]) == [ta, tb]

    reps = (await http.get(f"/v1/topics/{tb}/reports", headers=hb)).json()
    assert [x["id"] for x in reps] == [str(rep_b)] and reps[0]["status"] == "pending"
    r = await http.get(f"/v1/reports/{rep_b}", headers=hb)
    assert r.status_code == 200
    rb = r.json()
    assert rb["content_md"] == "# r" and rb["status"] == "pending"
    assert rb["items"][0]["article_id"] == "art1" and rb["items"][0]["title"] == "title art1"
    assert (await http.get(f"/v1/reports/{rep_a}", headers=hadm)).status_code == 200
    assert (await http.get(f"/v1/reports/{uuid4()}", headers=hb)).status_code == 404

    detail = (await http.get(f"/v1/topics/{tb}", headers=hb)).json()
    assert detail["feedback"] == {"up": 0, "down": 0}
    assert [x["id"] for x in detail["last_reports"]] == [str(rep_b)]
    assert detail["profile_summary"]["version"] == 1
    assert detail["next_runs"]["next_report_at"] is not None


async def test_topic_actions_regenerate_report_delete(http, db, redis, clock):
    a, h = await mkuser(db, "a@x.io")
    tid = await mktopic(db, a, "act-0001")
    r = await http.post(f"/v1/topics/{tid}/regenerate", headers=h)
    assert r.status_code == 202
    assert [
        (q["topic_id"], q["reason"]) for q in await entries(redis, streams.PROFILE_REQUESTS)
    ] == [(tid, "regenerate")]
    r = await http.post(f"/v1/topics/{tid}/report", headers=h)
    assert r.status_code == 202
    reqs = await entries(redis, streams.REPORT_REQUESTS)
    assert reqs[0]["topic_id"] == tid
    assert datetime.fromisoformat(reqs[0]["scheduled_at"]) == NOW
    await http.patch(f"/v1/topics/{tid}", headers=h, json={"status": "paused"})
    assert (await http.post(f"/v1/topics/{tid}/report", headers=h)).status_code == 409
    assert (await http.delete(f"/v1/topics/{tid}", headers=h)).status_code == 204
    assert (await http.delete(f"/v1/topics/{tid}", headers=h)).status_code == 204
    assert (await http.post(f"/v1/topics/{tid}/regenerate", headers=h)).status_code == 409
    assert [t["id"] for t in (await http.get("/v1/topics", headers=h)).json()] == []
    listed = (await http.get("/v1/topics", headers=h, params={"include_deleted": True})).json()
    assert [t["status"] for t in listed] == ["deleted"]
    assert (await http.get(f"/v1/topics/{tid}", headers=h)).json()["status"] == "deleted"
    assert (await http.get("/v1/topics/nope-0000", headers=h)).status_code == 404


# --------------------------------------------------------------------------- profile


async def test_put_profile_creates_new_version(http, db, redis):
    a, h = await mkuser(db, "a@x.io")
    src = await mksource(db)
    tid = await mktopic(db, a, "prof-0001")
    body = profile(source_ids=[src, "not-in-catalog"]).model_dump(mode="json")
    body["proposed_feeds"] = ["https://example.com/feed.xml"]
    r = await http.put(f"/v1/topics/{tid}/profile", headers=h, json=body)
    assert r.status_code == 200, r.text
    out = r.json()
    assert out["version"] == 2
    assert any("not-in-catalog" in n for n in out["notes"])
    async with db.connect() as c:
        active = await tr.get_active_profile(c, tid)
        linked = (
            (
                await c.execute(
                    text(
                        "SELECT source_id FROM topic_sources WHERE topic_id=:t AND profile_version=2"
                    ),
                    {"t": tid},
                )
            )
            .scalars()
            .all()
        )
    assert active.version == 2 and active.created_by == "user"
    assert active.profile.source_ids == [src] and active.profile.proposed_feeds == []
    assert linked == [src]
    evs = await entries(redis, streams.TOPICS)
    assert [(e["op"], e["version"]) for e in evs] == [("profile_activated", 2)]
    detail = (await http.get(f"/v1/topics/{tid}", headers=h)).json()
    assert detail["profile_summary"]["version"] == 2
    assert detail["profile_summary"]["created_by"] == "user"

    unrepairable = profile().model_dump(mode="json")
    unrepairable["queries"] = {"it": ["aa", "aa", "aa"]}
    r = await http.put(f"/v1/topics/{tid}/profile", headers=h, json=unrepairable)
    assert r.status_code == 422
    r = await http.put(f"/v1/topics/{tid}/profile", headers=h, json={"description": "x"})
    assert r.status_code == 422
    async with db.connect() as c:
        assert (await tr.get_active_profile(c, tid)).version == 2


async def test_put_profile_rejects_oversized_description(http, db, redis):
    a, h = await mkuser(db, "a@x.io")
    tid = await mktopic(db, a, "prof-0002")
    body = profile().model_dump(mode="json")
    body["description"] = "x" * 501
    r = await http.put(f"/v1/topics/{tid}/profile", headers=h, json=body)
    assert r.status_code == 422
    body["description"] = "x" * 500
    r = await http.put(f"/v1/topics/{tid}/profile", headers=h, json=body)
    assert r.status_code == 200, r.text


# --------------------------------------------------------------------------- feedback


async def test_feedback_token_endpoint(http, db):
    a, h = await mkuser(db, "a@x.io")
    b, _ = await mkuser(db, "b@x.io")
    tid = await mktopic(db, a, "fb-0001")
    tid_b = await mktopic(db, b, "fbb-0002")
    await link_article(db, "art1", [tid], {tid: 0.9})
    exp = NOW + timedelta(days=30)
    up = auth.sign_feedback(SECRET, a.id, tid, "art1", 1, exp)
    down = auth.sign_feedback(SECRET, a.id, tid, "art1", -1, exp)

    async def votes():
        async with db.connect() as c:
            return (await c.execute(text("SELECT user_id, vote, source FROM feedback"))).all()

    # GET only renders a confirmation page (link scanners must not vote)
    r = await http.get(f"/v1/feedback/t/{up}")
    assert r.status_code == 200 and "Conferma voto" in r.text
    assert f'<form method="post" action="/v1/feedback/t/{up}">' in r.text
    assert "<script" not in r.text
    assert r.headers["content-type"].startswith("text/html")
    assert r.headers["cache-control"] == "no-store"
    assert r.headers["referrer-policy"] == "no-referrer"
    assert r.headers["x-robots-tag"] == "noindex"
    assert "default-src 'none'" in r.headers["content-security-policy"]
    assert "form-action 'self'" in r.headers["content-security-policy"]
    assert await votes() == []

    r = await http.post(f"/v1/feedback/t/{up}")
    assert r.status_code == 200 and "Grazie, voto registrato" in r.text
    assert await votes() == [(a.id, 1, "email")]
    r = await http.post(f"/v1/feedback/t/{down}")
    assert r.status_code == 200
    assert await votes() == [(a.id, -1, "email")]  # one row per (user, topic, article)

    head, sig = up.split(".")
    tampered = [
        head[:5] + ("A" if head[5] != "A" else "B") + head[6:] + "." + sig,
        head + "." + sig[:-2],
        "garbage",
        auth.sign_feedback(SECRET, a.id, tid, "art1", 1, NOW - timedelta(seconds=1)),
        auth.sign_feedback("x" * 32, a.id, tid, "art1", 1, exp),
        auth.sign_feedback(SECRET, a.id, tid_b, "art1", 1, exp),  # topic not owned by a
    ]
    bodies = set()
    for tok in tampered:
        for method in ("get", "post"):
            r = await getattr(http, method)(f"/v1/feedback/t/{tok}")
            assert r.status_code == 400, (method, tok)
            bodies.add(r.text)
    assert len(bodies) == 1  # generic, no detail about the failure
    assert await votes() == [(a.id, -1, "email")]

    # authenticated vote via API, then counts in the topic detail
    r = await http.post(
        "/v1/feedback", headers=h, json={"topic_id": tid, "article_id": "art1", "vote": 1}
    )
    assert r.status_code == 200
    detail = (await http.get(f"/v1/topics/{tid}", headers=h)).json()
    assert detail["feedback"] == {"up": 1, "down": 0}
    for bad in (
        {"topic_id": tid, "article_id": "art1", "vote": 0},
        {"topic_id": tid, "article_id": "art1", "vote": 2},
    ):
        assert (await http.post("/v1/feedback", headers=h, json=bad)).status_code == 422
    r = await http.post(
        "/v1/feedback", headers=h, json={"topic_id": tid, "article_id": "other", "vote": 1}
    )
    assert r.status_code == 404


async def test_feedback_page_escapes_subject(http, db):
    a, _ = await mkuser(db, "a@x.io")
    tid = await mktopic(db, a, "xss-0001")
    async with db.begin() as c:
        await tr.update_topic(c, tid, subject="<script>alert(1)</script>")
    tok = auth.sign_feedback(SECRET, a.id, tid, "art1", 1, NOW + timedelta(days=1))
    for method in ("get", "post"):
        r = await getattr(http, method)(f"/v1/feedback/t/{tok}")
        assert r.status_code == 200
        assert "<script>" not in r.text and "&lt;script&gt;" in r.text


def test_feedback_tokens_redacted_in_access_log():
    import logging

    from newsagent.api.app import RedactFeedbackTokens

    rec = logging.LogRecord(
        "uvicorn.access",
        logging.INFO,
        __file__,
        1,
        '%s - "%s %s HTTP/%s" %d',
        ("1.2.3.4:5", "GET", "/v1/feedback/t/abc.def?x=1", "1.1", 200),
        None,
    )
    assert RedactFeedbackTokens().filter(rec) is True
    assert "abc.def" not in rec.getMessage() and "/v1/feedback/t/[redacted]" in rec.getMessage()


def test_create_app_installs_redaction_and_warns_open_mode(engine, bus, redis, capsys):
    import logging

    from newsagent.api.app import RedactFeedbackTokens
    from newsagent.common.logging import configure_logging

    configure_logging("api")
    make_app(engine, bus, redis, Clock(), api_key="")
    out = capsys.readouterr().out
    assert "admin_routes_open" in out
    make_app(engine, bus, redis, Clock())
    assert "admin_routes_open" not in capsys.readouterr().out
    filters = logging.getLogger("uvicorn.access").filters
    assert sum(isinstance(f, RedactFeedbackTokens) for f in filters) == 1  # idempotent


# --------------------------------------------------------------------------- sources, channels


async def test_sources_admin_only_for_writes(http, db):
    _, hu = await mkuser(db, "u@x.io")
    _, ha = await mkuser(db, "root@x.io", role="admin")
    src = await mksource(db)
    r = await http.get("/v1/sources", headers=hu)
    assert r.status_code == 200 and [s["id"] for s in r.json()] == [src]
    assert "config" not in r.json()[0]  # feed URLs may carry private tokens: admins only
    r = await http.get("/v1/sources", headers=ha)
    assert r.json()[0]["config"] == {"feeds": ["https://www.ecb.europa.eu/rss/press.html"]}
    new = {
        "id": "fed-press",
        "name": "Fed press",
        "domain": "federalreserve.gov",
        "family": "institution",
        "authority": "official",
        "access": "rss",
        "provider": "rss",
        "config": {"feeds": ["https://www.federalreserve.gov/feeds/press_all.xml"]},
        "languages": ["en"],
        "tags": ["macro"],
        "min_interval_s": 1800,
    }
    assert (await http.post("/v1/sources", headers=hu, json=new)).status_code == 403
    r = await http.patch(f"/v1/sources/{src}", headers=hu, json={"status": "disabled"})
    assert r.status_code == 403

    r = await http.post("/v1/sources", headers=ha, json=new)
    assert r.status_code == 201 and r.json()["created_by"] == "user"
    assert (await http.post("/v1/sources", headers=ha, json=new)).status_code == 409
    assert (await http.post("/v1/sources", headers=ha, json={"id": "x"})).status_code == 422
    r = await http.patch(f"/v1/sources/{src}", headers=ha, json={"status": "disabled"})
    assert r.status_code == 200 and r.json()["status"] == "disabled"
    r = await http.patch(f"/v1/sources/{src}", headers=ha, json={"status": "degraded"})
    assert r.status_code == 422
    assert (await http.patch("/v1/sources/nope", headers=ha, json={"name": "n"})).status_code == 404

    async with db.begin() as c:
        await tr.record_source_fetch(c, src, NOW, NOW, "error", 0, "timeout")
    r = await http.get(f"/v1/sources/{src}/health", headers=hu)
    assert r.status_code == 200
    health = r.json()
    assert health["status"] == "disabled" and health["consecutive_failures"] == 1
    assert health["recent_fetches"][0]["status"] == "error"
    assert "error" not in health["recent_fetches"][0]  # raw errors: admins only
    admin_health = (await http.get(f"/v1/sources/{src}/health", headers=ha)).json()
    assert admin_health["recent_fetches"][0]["error"] == "timeout"
    assert (await http.get("/v1/sources/nope/health", headers=hu)).status_code == 404


async def test_me_channels(http, db, redis):
    u, hu = await mkuser(db, "u@x.io")
    _, ha = await mkuser(db, "root@x.io", role="admin")
    r = await http.post("/v1/me/channels", headers=hu, json={"kind": "email", "address": "u@x.io"})
    assert r.status_code == 201 and r.json()["verified"] is False
    assert r.json()["verification"] == "pending_admin"
    r = await http.post("/v1/me/channels", headers=ha, json={"kind": "telegram", "address": "123"})
    assert r.status_code == 201 and r.json()["verified"] is True
    assert "verification" not in r.json()
    for bad in ({"kind": "sms", "address": "1"}, {"kind": "email", "address": "nope"}):
        assert (await http.post("/v1/me/channels", headers=hu, json=bad)).status_code == 422
    assert (await http.get("/v1/me/channels", headers=hu)).json() == [
        {"kind": "email", "address": "u@x.io", "verified": False}
    ]
    async with db.begin() as c:  # verified by an admin: re-adding must not downgrade it
        await tr.add_channel(c, u.id, "email", "u@x.io", verified=True)
    await http.post("/v1/me/channels", headers=hu, json={"kind": "email", "address": "u@x.io"})
    assert (await http.get("/v1/me/channels", headers=hu)).json()[0]["verified"] is True
    params = {"kind": "email", "address": "u@x.io"}
    assert (await http.delete("/v1/me/channels", headers=hu, params=params)).status_code == 204
    assert (await http.delete("/v1/me/channels", headers=hu, params=params)).status_code == 404
    assert (await http.get("/v1/me/channels", headers=hu)).json() == []
    # every successful change tells the registries to refresh (not the 404)
    evs = [e for e in await entries(redis, streams.TOPICS) if e["owner_id"] == str(u.id)]
    assert [(e["op"], e["topic_id"]) for e in evs] == [("channels_changed", None)] * 3


# --------------------------------------------------------------------------- auth / startup


async def test_legacy_api_key_alias_admin(http, db, redis):
    legacy = {"X-API-Key": LEGACY}
    # no admin user yet: the alias has nobody to act as
    assert (await http.get("/v1/topics", headers=legacy)).status_code == 401
    admin, _ = await mkuser(db, "root@x.io", role="admin")
    other, ho = await mkuser(db, "u@x.io")
    await mktopic(db, other, "theirs-0001")
    r = await http.post(
        "/v1/topics", headers=legacy, json={"subject": "Momentum cross-asset", "report_every": "1d"}
    )
    assert r.status_code == 202
    assert (await topic_row(db, r.json()["id"])).owner_id == admin.id
    ids = {t["id"] for t in (await http.get("/v1/topics", headers=legacy)).json()}
    assert ids == {"theirs-0001", r.json()["id"]}  # admin sees every topic
    assert (await http.get("/v1/topics/theirs-0001", headers=legacy)).status_code == 200
    # phase-1 admin routes: legacy key and admin users ok, plain users forbidden
    assert (await http.get("/articles", headers=legacy)).status_code == 200
    assert (await http.get("/articles", headers=ho)).status_code == 403
    assert (await http.get("/dlq", headers=ho)).status_code == 403
    _, hadm2 = await mkuser(db, "root2@x.io", role="admin")
    assert (await http.get("/articles", headers=hadm2)).status_code == 200
    # a revoked key stops working
    async with db.begin() as c:
        await c.execute(text("UPDATE api_keys SET revoked_at = now()"))
    assert (await http.get("/v1/topics", headers=ho)).status_code == 401


async def test_check_startup_prod_rules(db):
    await check_startup(Settings(env="dev"), db)  # dev: never refuses
    prod = {"env": "prod", "feedback_secret": SECRET, "public_base_url": "https://n.example.com"}
    with pytest.raises(RuntimeError, match="ADMIN_API_KEY"):
        await check_startup(Settings(**prod), db)
    await check_startup(Settings(**prod, admin_api_key="nsa_" + "k" * 30), db)
    await mkuser(db, "a@x.io")
    await check_startup(Settings(**prod), db)
    with pytest.raises(RuntimeError, match="FEEDBACK_SECRET"):
        await check_startup(Settings(env="prod", feedback_secret="short"), db)


def test_create_app_prod_requires_feedback_secret(engine, bus, redis):
    url = "https://n.example.com"
    with pytest.raises(RuntimeError, match="FEEDBACK_SECRET"):
        make_app(engine, bus, redis, Clock(), env="prod", feedback_secret="", public_base_url=url)
    with pytest.raises(RuntimeError, match="PUBLIC_BASE_URL"):  # default http://localhost
        make_app(engine, bus, redis, Clock(), env="prod", api_key="")
    # users checked at startup
    make_app(engine, bus, redis, Clock(), env="prod", api_key="", public_base_url=url)


class FailingBus:
    def __init__(self, inner, fail_on: str) -> None:
        self.inner, self.fail_on = inner, fail_on

    async def publish(self, stream, event):
        if stream == self.fail_on:
            raise ConnectionError("redis down")
        return await self.inner.publish(stream, event)


@pytest.mark.parametrize("fail_on", [streams.PROFILE_REQUESTS, streams.TOPICS])
async def test_create_publish_failure_persists_nothing(db, bus, redis, clock, fail_on):
    u, h = await mkuser(db, "a@x.io")
    app = make_app(db, FailingBus(bus, fail_on), redis, clock)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        r = await c.post(
            "/v1/topics", headers=h, json={"subject": "Spread BTP", "report_every": "1d"}
        )
    assert r.status_code == 503
    assert "{id}" not in r.json()["detail"]
    async with db.connect() as c:
        assert await tr.list_topics(c, owner_id=None) == []
    assert int(await redis.get(f"rl:topics:{u.id}:{NOW:%Y%m%d%H}") or 0) == 0  # refunded


async def test_rate_limit_charged_only_on_success(http, db, redis):
    u, h = await mkuser(db, "small@x.io", max_active=2)
    payload = {"subject": "Inflazione area euro", "report_every": "1d"}
    for _ in range(4):  # 2 ok + 2 rejected by the 409 capacity check
        await http.post("/v1/topics", headers=h, json=payload)
    key = f"rl:topics:{u.id}:{NOW:%Y%m%d%H}"
    assert int(await redis.get(key)) == 2
    assert 0 < await redis.ttl(key) <= 7200


async def test_concurrent_creates_respect_capacity(db, bus, redis, clock):
    import asyncio

    u, h = await mkuser(db, "small@x.io", max_active=2)
    app = make_app(db, bus, redis, clock)
    payload = {"subject": "Inflazione area euro", "report_every": "1d"}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        rs = await asyncio.gather(
            *(c.post("/v1/topics", headers=h, json=payload) for _ in range(6))
        )
    assert sorted(r.status_code for r in rs) == [202, 202, 409, 409, 409, 409]
    async with db.connect() as c:
        assert len(await tr.list_topics(c, owner_id=u.id)) == 2
    assert await redis.xlen(streams.PROFILE_REQUESTS) == 2
    assert int(await redis.get(f"rl:topics:{u.id}:{NOW:%Y%m%d%H}")) == 2


async def test_resume_without_profile_requests_profiling(http, db, redis, clock):
    a, h = await mkuser(db, "a@x.io")
    for _ in range(10):  # exhaust the hourly creation budget: resume must not be limited
        await redis.incr(f"rl:topics:{a.id}:{NOW:%Y%m%d%H}")
    row = tr.TopicRow(
        id="noprof-0001",
        owner_id=a.id,
        subject="s",
        status="paused",
        report_every="1d",
        fetch_every_s=3600,
        created_at=NOW,
        updated_at=NOW,
    )
    async with db.begin() as c:
        await tr.insert_topic(c, row)
    r = await http.patch("/v1/topics/noprof-0001", headers=h, json={"status": "active"})
    assert r.status_code == 200 and r.json()["status"] == "profiling"
    reqs = await entries(redis, streams.PROFILE_REQUESTS)
    assert [(q["topic_id"], q["reason"]) for q in reqs] == [("noprof-0001", "regenerate")]


async def test_put_profile_on_error_topic_checks_capacity(http, db, redis):
    a, h = await mkuser(db, "a@x.io")
    async with db.begin() as c:
        await c.execute(update(users).where(users.c.id == a.id).values(max_active_topics=1))
    await mktopic(db, a, "live-0001")
    await mktopic(db, a, "err-0002", status="error")
    body = profile().model_dump(mode="json")
    r = await http.put("/v1/topics/err-0002/profile", headers=h, json=body)
    assert r.status_code == 409
    assert (await topic_row(db, "err-0002")).status == "error"
    async with db.connect() as c:
        assert (await tr.get_active_profile(c, "err-0002")).version == 1
    await http.delete("/v1/topics/live-0001", headers=h)
    r = await http.put("/v1/topics/err-0002/profile", headers=h, json=body)
    assert r.status_code == 200
    assert (await topic_row(db, "err-0002")).status == "active"


async def test_regenerate_on_error_topic_checks_capacity(http, db, redis):
    a, h = await mkuser(db, "a@x.io")
    async with db.begin() as c:
        await c.execute(update(users).where(users.c.id == a.id).values(max_active_topics=1))
    await mktopic(db, a, "live-0001")
    await mktopic(db, a, "err-0002", status="error", status_reason="profiling_stalled: x")
    r = await http.post("/v1/topics/err-0002/regenerate", headers=h)
    assert r.status_code == 409
    assert await entries(redis, streams.PROFILE_REQUESTS) == []
    # the owner sees why the topic is in error
    detail = (await http.get("/v1/topics/err-0002", headers=h)).json()
    assert detail["status"] == "error" and detail["status_reason"] == "profiling_stalled: x"
    await http.delete("/v1/topics/live-0001", headers=h)
    r = await http.post("/v1/topics/err-0002/regenerate", headers=h)
    assert r.status_code == 202
    reqs = await entries(redis, streams.PROFILE_REQUESTS)
    assert [q["topic_id"] for q in reqs] == ["err-0002"]


async def test_create_publishes_before_commit(db, bus, redis, clock):
    """Ruling: the profile request is published inside the create transaction, so a Redis
    failure rolls the topic back (the profiler retries requests that race the commit)."""
    _, h = await mkuser(db, "a@x.io")
    seen: list[bool] = []

    class Spy:
        async def publish(self, stream, event):
            if stream == streams.PROFILE_REQUESTS:
                async with db.connect() as c:  # separate connection: sees committed rows only
                    seen.append(await tr.get_topic(c, event.topic_id, owner_id=None) is not None)
            return await bus.publish(stream, event)

    app = make_app(db, Spy(), redis, clock)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        r = await c.post(
            "/v1/topics", headers=h, json={"subject": "Spread BTP", "report_every": "1d"}
        )
    assert r.status_code == 202
    assert seen == [False]  # not committed yet when published
    assert (await topic_row(db, r.json()["id"])) is not None
