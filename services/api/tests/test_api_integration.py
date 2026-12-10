import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from newsagent.api.app import create_app
from newsagent.common.db import repository as repo
from newsagent.common.settings import Settings
from newsagent.contracts import streams
from newsagent.contracts.config import load_topics
from newsagent.contracts.events import DeadLetter, EnrichedArticle, Entity, RawArticle
from sqlalchemy import text

pytestmark = pytest.mark.integration

T = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
KEY = {"X-API-Key": "secret"}

YAML = """
tenants:
  - id: me
  - id: other
topics:
  - id: t1
    tenant: me
    description: d
    queries: [q]
    providers:
      rss: {feeds: [http://x]}
      gdelt: {}
  - id: t2
    tenant: other
    description: d
    queries: [q]
    providers:
      rss: {feeds: [http://y]}
"""


@pytest.fixture
def cfg(tmp_path):
    p = tmp_path / "topics.yaml"
    p.write_text(YAML)
    return load_topics(p)


PUBLIC_URL = "https://news.example.com"


def make_app(engine, bus, redis, cfg, api_key="secret", env="dev"):
    return create_app(Settings(api_key=api_key, env=env), engine, bus, redis, lambda: cfg)


def client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t")


@pytest.fixture
async def http(engine, bus, redis, cfg):
    app = make_app(engine, bus, redis, cfg)
    async with client(app) as c:
        yield c


def test_prod_startup_rules(engine, bus, redis, cfg):
    # Extended rule (spec 7.1): the legacy key is optional in prod (users authenticate with
    # their own keys); FEEDBACK_SECRET is required. The user check lives in check_startup.
    with pytest.raises(RuntimeError, match="FEEDBACK_SECRET"):
        make_app(engine, bus, redis, cfg, api_key="secret", env="prod")
    create_app(
        Settings(api_key="", env="prod", feedback_secret="s" * 32, public_base_url=PUBLIC_URL),
        engine,
        bus,
        redis,
        lambda: cfg,
    )


async def test_401_without_key(http):
    r = await http.get("/articles")
    assert r.status_code == 401
    assert r.json() == {"detail": "invalid api key"}
    r = await http.get("/articles", headers={"X-API-Key": "wrong"})
    assert r.status_code == 401


async def test_200_with_key(http):
    r = await http.get("/articles", headers=KEY)
    assert r.status_code == 200
    assert isinstance(r.json(), list)


async def test_dev_without_configured_key_is_open(engine, bus, redis, cfg):
    app = make_app(engine, bus, redis, cfg, api_key="", env="dev")
    async with client(app) as c:
        assert (await c.get("/articles")).status_code == 200


async def test_health_public(http):
    assert (await http.get("/health")).status_code == 200
    r = await http.get("/ready")
    assert r.status_code == 200
    assert r.json()["redis"] is True and r.json()["postgres"] is True
    m = await http.get("/metrics")
    assert m.status_code == 200
    assert "dlq_depth" in m.text


async def test_dashboard_serves_static_assets_without_exposing_article_data(http):
    dashboard = await http.get("/")
    assert dashboard.status_code == 200
    assert "Feed operativo" in dashboard.text
    assert dashboard.headers["x-robots-tag"] == "noindex, nofollow"
    assert dashboard.headers["cache-control"] == "no-store"
    assert (await http.get("/dashboard/styles.css")).status_code == 200
    assert (await http.get("/dashboard/app.js")).status_code == 200


async def test_ready_503_when_redis_down(engine, bus, cfg):
    class Dead:
        async def ping(self):
            raise ConnectionError("down")

    app = make_app(engine, bus, Dead(), cfg)
    async with client(app) as c:
        r = await c.get("/ready")
    assert r.status_code == 503
    assert r.json()["redis"] is False and r.json()["postgres"] is True


async def seed(engine, aid, topics, ingested, enriched_at, relevance=None):
    r = RawArticle(
        article_id=aid,
        topic_ids=topics,
        provider="rss",
        source_domain="example.com",
        url=f"https://example.com/{aid}",
        title=f"title {aid}",
        summary=None,
        published_at=ingested,
        ingested_at=ingested,
        provider_payload={},
    )
    e = EnrichedArticle(
        raw=r,
        cluster_id=f"c-{aid}",
        is_canonical=True,
        lang="en",
        body_text="b",
        entities=[Entity(type="ticker", value="AAPL", confidence=0.9)],
        relevance=relevance or {t: 0.8 for t in topics},
        sentiment=0.1,
        enrichment_version="v1",
        enriched_at=enriched_at,
    )
    async with engine.begin() as c:
        await repo.insert_article(c, r)
        await repo.insert_cluster(c, aid, e.cluster_id, e.is_canonical, r.ingested_at)
        await repo.insert_enrichment(c, e)


@pytest.fixture
async def seeded(engine, conn):  # conn truncates tables
    await conn.commit()
    await seed(engine, "a1", ["t1"], T, T)
    await seed(engine, "a2", ["t2"], T + timedelta(minutes=1), T + timedelta(minutes=1))
    yield
    await conn.execute(
        text(
            "TRUNCATE articles, article_topics, clusters, enrichments, sink_deliveries, "
            "users, api_keys, user_channels, topics, topic_profiles, sources, "
            "topic_sources, source_fetches, topic_runs, reports, report_items, feedback"
        )
    )
    await conn.commit()


async def test_articles_as_of(http, seeded):
    r = await http.get("/articles", headers=KEY)
    assert {a["article_id"] for a in r.json()} == {"a1", "a2"}
    as_of = (T + timedelta(seconds=30)).isoformat()
    r = await http.get("/articles", headers=KEY, params={"as_of": as_of})
    assert [a["article_id"] for a in r.json()] == ["a1"]


async def test_naive_datetime_422(http):
    r = await http.get("/articles", headers=KEY, params={"as_of": "2026-01-01T12:00:00"})
    assert r.status_code == 422


async def test_tenant_filter(http, seeded):
    r = await http.get("/articles", headers=KEY, params={"tenant": "me"})
    assert [a["article_id"] for a in r.json()] == ["a1"]
    r = await http.get("/articles", headers=KEY, params={"tenant": "me", "topic_id": "t2"})
    assert r.json() == []
    r = await http.get("/articles", headers=KEY, params={"tenant": "nope"})
    assert r.status_code == 404
    r = await http.get("/articles", headers=KEY, params={"topic_id": "t2"})
    assert [a["article_id"] for a in r.json()] == ["a2"]


async def test_limit_bounds(http):
    for bad in (0, 501):
        r = await http.get("/articles", headers=KEY, params={"limit": bad})
        assert r.status_code == 422
    assert (await http.get("/articles", headers=KEY, params={"limit": 500})).status_code == 200


async def put_dlq(redis, payload, stream=streams.JOBS, mid="1-0", error="boom"):
    dl = DeadLetter(
        stream=stream, message_id=mid, payload=payload, error=error, attempts=5, failed_at=T
    )
    return await redis.xadd(streams.DLQ, {"data": dl.model_dump_json()})


async def test_dlq_replay_roundtrip(http, redis):
    job = {
        "schema_version": 1,
        "job_id": "j1",
        "topic_id": "t1",
        "provider": "rss",
        "params": {},
        "requested_at": T.isoformat(),
    }
    dlq_id = await put_dlq(redis, job)
    r = await http.get("/dlq", headers=KEY, params={"limit": 10})
    assert r.status_code == 200
    body = r.json()
    assert body[0]["message_id"] == dlq_id
    assert body[0]["stream"] == streams.JOBS and body[0]["error"] == "boom"
    assert body[0]["attempts"] == 5 and body[0]["payload"] == job

    r = await http.post(f"/dlq/{dlq_id}/replay", headers=KEY)
    assert r.status_code == 202
    assert r.json() == {"replayed": dlq_id, "stream": streams.JOBS}
    entries = await redis.xrange(streams.JOBS)
    assert len(entries) == 1 and json.loads(entries[0][1]["data"]) == job
    assert await redis.xlen(streams.DLQ) == 0

    r = await http.post(f"/dlq/{dlq_id}/replay", headers=KEY)
    assert r.status_code == 404


async def test_dlq_replay_malformed_refused(http, redis):
    dlq_id = await put_dlq(redis, {"raw": "not json"})
    r = await http.post(f"/dlq/{dlq_id}/replay", headers=KEY)
    assert r.status_code == 409
    assert await redis.xlen(streams.DLQ) == 1


async def test_dlq_limit_bounds(http):
    assert (await http.get("/dlq", headers=KEY, params={"limit": 0})).status_code == 422
    assert (await http.get("/dlq", headers=KEY, params={"limit": 501})).status_code == 422


async def test_jobs_trigger_all_providers(http, redis):
    r = await http.post("/jobs", headers=KEY, json={"topic_id": "t1"})
    assert r.status_code == 202
    ids = r.json()["job_ids"]
    assert len(ids) == 2
    entries = await redis.xrange(streams.JOBS)
    jobs = [json.loads(f["data"]) for _, f in entries]
    assert {j["provider"] for j in jobs} == {"rss", "gdelt"}
    assert {j["job_id"] for j in jobs} == set(ids)
    assert next(j for j in jobs if j["provider"] == "rss")["params"] == {"feeds": ["http://x"]}


async def test_jobs_messages_carry_trace_id(http, redis):
    r = await http.post("/jobs", headers=KEY, json={"topic_id": "t1"})
    ids = set(r.json()["job_ids"])
    entries = await redis.xrange(streams.JOBS)
    traces = {f["trace_id"] for _, f in entries}
    assert traces == ids
    for _, f in entries:
        assert f["trace_id"] == json.loads(f["data"])["job_id"]


async def test_jobs_single_provider_and_unknown(http, redis):
    r = await http.post("/jobs", headers=KEY, json={"topic_id": "t1", "provider": "gdelt"})
    assert r.status_code == 202 and len(r.json()["job_ids"]) == 1
    r = await http.post("/jobs", headers=KEY, json={"topic_id": "t1", "provider": "finnhub"})
    assert r.status_code == 404
    r = await http.post("/jobs", headers=KEY, json={"topic_id": "zzz"})
    assert r.status_code == 404
    r = await http.post("/jobs", json={"topic_id": "t1"})
    assert r.status_code == 401


async def test_config_load_error_503(engine, bus, redis):
    def boom():
        raise ValueError("bad yaml")

    app = create_app(Settings(api_key="secret"), engine, bus, redis, boom)
    async with client(app) as c:
        r = await c.post("/jobs", headers=KEY, json={"topic_id": "t1"})
        assert r.status_code == 503
        r = await c.get("/articles", headers=KEY, params={"tenant": "me"})
        assert r.status_code == 503


async def test_replay_partial_and_invalid_ids_404(http, redis):
    dlq_id = await put_dlq(redis, {"schema_version": 1})
    ms = dlq_id.split("-")[0]
    for bad in (ms, "abc", "0-0", "1-2-3"):
        r = await http.post(f"/dlq/{bad}/replay", headers=KEY)
        assert r.status_code == 404, bad
    assert await redis.xlen(streams.DLQ) == 1
    assert await redis.xlen(streams.JOBS) == 0


async def test_replay_unlisted_stream_409(http, redis):
    dlq_id = await put_dlq(redis, {"a": 1}, stream="evil.stream")
    r = await http.post(f"/dlq/{dlq_id}/replay", headers=KEY)
    assert r.status_code == 409
    assert await redis.xlen(streams.DLQ) == 1


async def test_concurrent_replay_publishes_once(http, redis):
    import asyncio

    dlq_id = await put_dlq(redis, {"schema_version": 1, "k": 1})
    rs = await asyncio.gather(*(http.post(f"/dlq/{dlq_id}/replay", headers=KEY) for _ in range(5)))
    assert sorted(r.status_code for r in rs) == [202, 404, 404, 404, 404]
    assert await redis.xlen(streams.JOBS) == 1


async def test_openapi_and_docs_not_public_when_auth_on(http):
    for path in ("/openapi.json", "/docs", "/redoc"):
        assert (await http.get(path)).status_code != 200


async def test_dlq_requires_key(http):
    assert (await http.get("/dlq")).status_code == 401
    assert (await http.post("/dlq/1-0/replay")).status_code == 401


async def test_whitespace_key_is_stripped(engine, bus, redis, cfg):
    app = make_app(engine, bus, redis, cfg, api_key=" secret ")
    async with client(app) as c:
        assert (await c.get("/articles", headers=KEY)).status_code == 200
    app = create_app(
        Settings(api_key="  ", env="prod", feedback_secret="s" * 32, public_base_url=PUBLIC_URL),
        engine,
        bus,
        redis,
        lambda: cfg,
    )
    async with client(app) as c:  # a blank legacy key is no key: admin routes stay closed
        assert (await c.get("/articles")).status_code == 401
        assert (await c.get("/articles", headers={"X-API-Key": "  "})).status_code == 401


async def test_jobs_use_registry_config(engine, bus, redis, conn):
    """Production wiring: the topic config comes from the DB-backed TopicRegistry."""
    from newsagent.common.db import topics_repo as tr
    from newsagent.common.registry import TopicRegistry
    from newsagent.contracts.topics import TopicProfile

    await conn.commit()
    user = await tr.create_user(conn, "a@x.io")
    await tr.insert_topic(
        conn,
        tr.TopicRow(
            id="db-topic",
            owner_id=user.id,
            subject="s",
            status="active",
            report_every="1d",
            fetch_every_s=3600,
            created_at=T,
            updated_at=T,
        ),
    )
    p = TopicProfile(
        description="d",
        languages=["en"],
        queries={"en": ["q1", "q2", "q3"]},
        keywords_must_any=["alpha", "beta", "gamma", "delta", "omega"],
        search_providers=["gdelt"],
    )
    v = await tr.insert_profile(conn, "db-topic", p, "d", None, "user", {})
    await tr.activate_profile(conn, "db-topic", v, [])
    await conn.commit()
    registry = TopicRegistry(engine, redis, provider_limits={})
    await registry.refresh()
    app = create_app(Settings(api_key="secret"), engine, bus, redis, registry.current)
    async with client(app) as c:
        r = await c.post("/jobs", headers=KEY, json={"topic_id": "db-topic"})
        assert r.status_code == 202 and len(r.json()["job_ids"]) == 1
        r = await c.get("/articles", headers=KEY, params={"tenant": str(user.id)})
        assert r.status_code == 200
    jobs = [json.loads(f["data"]) for _, f in await redis.xrange(streams.JOBS)]
    assert [(j["topic_id"], j["provider"]) for j in jobs] == [("db-topic", "gdelt")]
    await conn.execute(text("TRUNCATE users, topics, topic_profiles, topic_sources"))
    await conn.commit()
