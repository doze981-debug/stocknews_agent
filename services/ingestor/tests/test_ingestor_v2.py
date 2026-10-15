"""FetchJob v2, source health recording and live topic config (Task 10)."""

from datetime import UTC, datetime, timedelta

import fakeredis
import httpx
import pytest
import structlog
import structlog.testing
from newsagent.common.db import topics_repo as tr
from newsagent.common.metrics import SOURCE_FETCH_TOTAL
from newsagent.contracts.config import TenantConfig, TopicConfig, TopicsConfig
from newsagent.contracts.events import (
    EnrichedArticle,
    FetchJob,
    FetchJobV2,
    RawArticle,
    SourceHealthEvent,
    TopicLink,
)
from newsagent.contracts.streams import LINKS, OPS, RAW
from newsagent.contracts.topics import SourceSpec
from newsagent.ingestor.service import Ingestor
from newsagent.plugins.provider import Disallowed, ProviderError, ProviderItem
from sqlalchemy import text

NOW = datetime(2026, 10, 10, 12, 0, tzinfo=UTC)


class FakeBus:
    def __init__(self) -> None:
        self.published: list[tuple[str, object]] = []

    async def publish(self, stream: str, event) -> str:
        self.published.append((stream, event))
        return "0-1"

    def on(self, stream: str) -> list:
        return [e for s, e in self.published if s == stream]


class FakeProvider:
    name = "fake"

    def __init__(self, items=None, error: Exception | None = None) -> None:
        self.items = items or []
        self.error = error
        self.calls: list[tuple[str, dict]] = []

    async def fetch(self, topic, params, http):
        self.calls.append((topic.id, params))
        if self.error:
            raise self.error
        return list(self.items)


def _topic(tid: str) -> TopicConfig:
    return TopicConfig(
        id=tid,
        tenant="x",
        description="d",
        queries=["q"],
        languages=["en"],
        alert_threshold=0.8,
        alerts_per_hour=3,
        digest_min_relevance=0.5,
    )


def _config(*tids: str) -> TopicsConfig:
    tenant = TenantConfig.model_validate({"id": "x", "alert_channels": []})
    return TopicsConfig(tenants=[tenant], topics=[_topic(t) for t in tids])


class Live:
    """Mutable config holder standing in for TopicRegistry.current."""

    def __init__(self, cfg: TopicsConfig) -> None:
        self.cfg = cfg

    def __call__(self) -> TopicsConfig:
        return self.cfg


def item(url="https://example.com/a", title="Hello") -> ProviderItem:
    return ProviderItem(url=url, title=title)


def v1(topic_id="t1") -> dict:
    return FetchJob(
        job_id="j1", topic_id=topic_id, provider="fake", params={"a": 1}, requested_at=NOW
    ).model_dump(mode="json")


def v2(topic_ids, source_id: str | None = "s1", params=None) -> dict:
    return FetchJobV2(
        job_id="j2",
        provider="fake",
        source_id=source_id,
        topic_ids=list(topic_ids),
        params=params or {"feeds": ["https://example.com/rss"]},
        requested_at=NOW,
    ).model_dump(mode="json")


@pytest.fixture
async def fredis():
    r = fakeredis.FakeAsyncRedis(decode_responses=True)
    yield r
    await r.aclose()


@pytest.fixture
async def http():
    async with httpx.AsyncClient() as client:
        yield client


def make(
    redis, http, provider, cfg, *, bus=None, engine=None, versions=None, clock=None
) -> Ingestor:
    versions = versions or {}
    return Ingestor(
        bus or FakeBus(),
        redis,
        cfg if callable(cfg) else (lambda: cfg),
        {"fake": provider},
        http,
        engine=engine,
        clock=clock or (lambda: NOW),
        profile_version=versions.get,
    )


async def test_v1_job_still_works(fredis, http):
    bus = FakeBus()
    provider = FakeProvider([item()])
    ing = make(fredis, http, provider, _config("t1", "t2"), bus=bus, versions={"t1": 4})
    await ing.handle_job(v1("t1"))
    await ing.handle_job(v1("t2"))
    assert provider.calls == [("t1", {"a": 1}), ("t2", {"a": 1})]
    [raw] = bus.on(RAW)
    assert raw.topic_ids == ["t1"] and raw.profile_versions == {"t1": 4}
    [link] = bus.on(LINKS)
    assert link.topic_id == "t2" and link.profile_version is None


async def test_v2_source_job_fans_out_to_topics(fredis, http):
    bus = FakeBus()
    provider = FakeProvider([item(), item("https://example.com/b", "B")])
    versions = {"t1": 1, "t2": 2, "t3": 7}
    ing = make(fredis, http, provider, _config("t1", "t2", "t3"), bus=bus, versions=versions)
    await ing.handle_job(v2(["t1", "t2", "t1"], params={"feeds": ["u"]}))
    assert len(provider.calls) == 1  # one fetch serves every topic
    assert provider.calls[0] == ("t1", {"feeds": ["u"]})
    raws = bus.on(RAW)
    assert len(raws) == 2
    assert all(r.topic_ids == ["t1", "t2"] for r in raws)
    assert all(r.profile_versions == {"t1": 1, "t2": 2} for r in raws)
    assert bus.on(LINKS) == []

    # Same items later for t2 (already linked) and t3 (new): only t3 gets a link per article.
    await ing.handle_job(v2(["t2", "t3"]))
    links = bus.on(LINKS)
    assert len(bus.on(RAW)) == 2
    assert sorted((lk.topic_id, lk.profile_version) for lk in links) == [("t3", 7), ("t3", 7)]
    assert {lk.article_id for lk in links} == {r.article_id for r in raws}


async def test_unknown_or_deleted_topic_ids_ignored_no_dlq(fredis, http):
    bus = FakeBus()
    provider = FakeProvider([item()])
    live = Live(_config("t1", "t2"))
    ing = make(fredis, http, provider, live, bus=bus)

    # Unknown ids are dropped, the valid ones are served.
    await ing.handle_job(v2(["gone", "t2"]))
    assert [c[0] for c in provider.calls] == ["t2"]
    assert bus.on(RAW)[0].topic_ids == ["t2"]

    # The registry changes (topic deleted): no valid topics -> acked (no raise), no fetch.
    live.cfg = _config("t1")
    await ing.handle_job(v2(["t2", "zzz"]))
    assert len(provider.calls) == 1
    assert len(bus.published) == 1


async def test_query_job_without_source_records_nothing(fredis, http):
    provider = FakeProvider([item()])
    ing = make(fredis, http, provider, _config("t1"))  # engine None: recording is skipped
    await ing.handle_job(v2(["t1"], source_id=None, params={"google_news": True}))
    assert provider.calls == [("t1", {"google_news": True})]


async def test_provider_error_acked_without_engine(fredis, http):
    provider = FakeProvider(error=ProviderError("boom"))
    ing = make(fredis, http, provider, _config("t1"))
    await ing.handle_job(v2(["t1"]))  # phase-1 semantics: no raise, next cycle retries
    assert await fredis.get("cb:fake:s1:fails") == "1"


async def test_breaker_is_per_source_for_source_jobs(fredis, http):
    provider = FakeProvider(error=ProviderError("boom"))
    ing = make(fredis, http, provider, _config("t1"))
    for _ in range(5):
        await ing.handle_job(v2(["t1"], source_id="bad"))
    await ing.handle_job(v2(["t1"], source_id="bad"))  # circuit open: skipped
    assert len(provider.calls) == 5
    await ing.handle_job(v2(["t1"], source_id="other"))  # unaffected
    assert len(provider.calls) == 6
    # query jobs keep the per-provider breaker key
    await ing.handle_job(v2(["t1"], source_id=None, params={"google_news": True}))
    assert await fredis.get("cb:fake:fails") == "1"


async def test_robots_disallow_does_not_trip_breaker(fredis, http):
    provider = FakeProvider(error=Disallowed("disallowed by robots.txt"))
    ing = make(fredis, http, provider, _config("t1"))
    for _ in range(8):
        await ing.handle_job(v2(["t1"], source_id="s1"))
    assert len(provider.calls) == 8  # never skipped
    assert await fredis.get("cb:fake:s1:fails") is None


# ------------------------------------------------------------------ integration (Postgres)


def _spec(sid: str) -> SourceSpec:
    return SourceSpec(
        id=sid,
        name=sid,
        domain="example.com",
        family="press",
        authority="press",
        access="rss",
        provider="rss",
        min_interval_s=900,
    )


async def _fetch_rows(conn, sid: str):
    return (
        await conn.execute(
            text(
                "select status, n_items, error from source_fetches "
                "where source_id = :s order by started_at"
            ),
            {"s": sid},
        )
    ).all()


@pytest.mark.integration
async def test_source_fetch_recorded_ok_and_error(engine, conn, fredis, http):
    await tr.upsert_source(conn, _spec("s1"), "seed")
    await conn.commit()
    ok_before = SOURCE_FETCH_TOTAL.labels("s1", "ok")._value.get()
    err_before = SOURCE_FETCH_TOTAL.labels("s1", "error")._value.get()

    ticks = iter(NOW + timedelta(minutes=i) for i in range(100))

    def clock():
        return next(ticks)

    ok = FakeProvider([item(), item("https://example.com/b", "B")])
    good_ing = make(fredis, http, ok, _config("t1"), engine=engine, clock=clock)
    await good_ing.handle_job(v2(["t1"]))

    bad = FakeProvider(error=ProviderError("boom"))
    bad_ing = make(fredis, http, bad, _config("t1"), engine=engine, clock=clock)
    await bad_ing.handle_job(v2(["t1"]))

    rows = await _fetch_rows(conn, "s1")
    assert [(r.status, r.n_items) for r in rows] == [("ok", 2), ("error", 0)]
    assert rows[0].error is None and "boom" in rows[1].error
    src = (
        await conn.execute(text("select consecutive_failures, status from sources where id='s1'"))
    ).one()
    assert src.consecutive_failures == 1 and src.status == "active"
    assert SOURCE_FETCH_TOTAL.labels("s1", "ok")._value.get() - ok_before == 1
    assert SOURCE_FETCH_TOTAL.labels("s1", "error")._value.get() - err_before == 1

    # Five consecutive failures degrade the source (breaker reset so every job fetches).
    # The 6th failure keeps it degraded: logged only on the transition.
    with structlog.testing.capture_logs() as logs:
        for _ in range(5):
            await fredis.delete("cb:fake:s1:fails", "cb:fake:s1:open_until")
            await bad_ing.handle_job(v2(["t1"]))
    assert [e["event"] for e in logs].count("source_degraded") == 1
    status = (await conn.execute(text("select status from sources where id='s1'"))).scalar_one()
    assert status == "degraded"


@pytest.mark.integration
async def test_unknown_source_not_recorded_but_items_published(engine, conn, fredis, http):
    bus = FakeBus()
    before = SOURCE_FETCH_TOTAL.labels("unknown", "ok")._value.get()
    provider = FakeProvider([item("https://example.com/fresh", "Fresh")])
    ing = make(fredis, http, provider, _config("t1"), bus=bus, engine=engine)
    await ing.handle_job(v2(["t1"], source_id="ghost"))  # deleted from the catalog
    assert [r.title for r in bus.on(RAW)] == ["Fresh"]
    assert await _fetch_rows(conn, "ghost") == []
    assert SOURCE_FETCH_TOTAL.labels("unknown", "ok")._value.get() - before == 1
    assert ("ghost", "ok") not in {
        tuple(s.labels.values()) for m in SOURCE_FETCH_TOTAL.collect() for s in m.samples
    }


class BrokenEngine:
    def begin(self):
        raise ConnectionError("db down")


async def test_db_error_while_recording_is_swallowed(fredis, http):
    bus = FakeBus()
    before = SOURCE_FETCH_TOTAL.labels("unknown", "ok")._value.get()
    provider = FakeProvider([item("https://example.com/c", "C")])
    ing = make(fredis, http, provider, _config("t1"), bus=bus, engine=BrokenEngine())
    await ing.handle_job(v2(["t1"], source_id="s1"))  # no raise: the job is acked
    assert [r.title for r in bus.on(RAW)] == ["C"]
    assert SOURCE_FETCH_TOTAL.labels("unknown", "ok")._value.get() - before == 1


@pytest.mark.integration
async def test_profile_versions_propagated_to_store(engine, conn, fredis, http):
    from newsagent.store.service import StoreService

    bus = FakeBus()
    versions = {"t1": 3, "t2": 5, "t3": 9}
    provider = FakeProvider([item()])
    ing = make(fredis, http, provider, _config("t1", "t2", "t3"), bus=bus, versions=versions)
    await ing.handle_job(v2(["t1", "t2"], source_id=None))
    await ing.handle_job(v1("t3"))
    [raw] = bus.on(RAW)
    [link] = bus.on(LINKS)
    assert isinstance(raw, RawArticle) and isinstance(link, TopicLink)

    store = StoreService(engine)
    enriched = EnrichedArticle(
        raw=raw,
        cluster_id="c1",
        is_canonical=True,
        lang="en",
        body_text=None,
        entities=[],
        relevance={},
        sentiment=None,
        enrichment_version="none",
        enriched_at=NOW,
    )
    await store.handle_link(link.model_dump(mode="json"))  # link may arrive first
    await store.handle_enriched(enriched.model_dump(mode="json"))
    rows = (
        await conn.execute(
            text(
                "select topic_id, profile_version from article_topics "
                "where article_id = :a order by topic_id"
            ),
            {"a": raw.article_id},
        )
    ).all()
    assert [tuple(r) for r in rows] == [("t1", 3), ("t2", 5), ("t3", 9)]


async def test_catalog_client_used_only_for_source_jobs(fredis, http):
    seen: list[object] = []

    class Recording(FakeProvider):
        async def fetch(self, topic, params, client):
            seen.append(client)
            return []

    catalog = httpx.AsyncClient()
    try:
        ing = Ingestor(
            FakeBus(),
            fredis,
            lambda: _config("t1"),
            {"fake": Recording()},
            http,
            catalog_http=catalog,
        )
        await ing.handle_job(v2(["t1"], source_id="s1"))  # catalog source job
        await ing.handle_job(v2(["t1"], source_id=None))  # query job
        await ing.handle_job(v1("t1"))  # phase-1 job
    finally:
        await catalog.aclose()
    assert seen == [catalog, http, http]


async def test_without_catalog_client_everything_uses_the_normal_one(fredis, http):
    seen: list[object] = []

    class Recording(FakeProvider):
        async def fetch(self, topic, params, client):
            seen.append(client)
            return []

    ing = Ingestor(FakeBus(), fredis, lambda: _config("t1"), {"fake": Recording()}, http)
    await ing.handle_job(v2(["t1"], source_id="s1"))
    assert seen == [http]


@pytest.mark.integration
async def test_robots_disallow_recorded_as_error_with_reason(engine, conn, fredis, http):
    await tr.upsert_source(conn, _spec("s1"), "seed")
    await conn.commit()
    ing = make(
        fredis,
        http,
        FakeProvider(error=Disallowed("disallowed by robots.txt")),
        _config("t1"),
        engine=engine,
    )
    await ing.handle_job(v2(["t1"]))
    rows = await _fetch_rows(conn, "s1")
    assert [(r.status, r.n_items) for r in rows] == [("error", 0)]
    assert rows[0].error.startswith("robots:")
    assert await fredis.get("cb:fake:s1:fails") is None


@pytest.mark.integration
async def test_robots_refusal_disables_source_with_reason_and_notifies(engine, conn, fredis, http):
    await tr.upsert_source(conn, _spec("s1"), "seed")
    await conn.commit()
    bus = FakeBus()
    provider = FakeProvider(error=Disallowed("disallowed by robots.txt"))
    ing = make(fredis, http, provider, _config("t1"), bus=bus, engine=engine)
    await ing.handle_job(v2(["t1"]))
    src = (await tr.get_sources(conn, ["s1"]))[0]
    assert src.status == "disabled"
    assert src.status_reason == "robots.txt disallows fetching this source"
    (ev,) = bus.on(OPS)  # the existing transition path notifies the operators
    assert (ev.source_id, ev.old_status, ev.new_status) == ("s1", "active", "disabled")
    assert "robots" in ev.reason
    await ing.handle_job(v2(["t1"]))  # already disabled: no second notification
    assert len(bus.on(OPS)) == 1
    # an admin re-enabling the source clears the automatic reason
    async with engine.begin() as c:
        src = await tr.update_source(c, "s1", status="active")
    assert src.status == "active" and src.status_reason is None


@pytest.mark.integration
async def test_temporary_robots_unavailability_does_not_disable(engine, conn, fredis, http):
    await tr.upsert_source(conn, _spec("s1"), "seed")
    await conn.commit()
    bus = FakeBus()
    provider = FakeProvider(error=Disallowed("robots.txt temporarily unavailable", temporary=True))
    ing = make(fredis, http, provider, _config("t1"), bus=bus, engine=engine)
    await ing.handle_job(v2(["t1"]))
    src = (await tr.get_sources(conn, ["s1"]))[0]
    assert src.status == "active" and src.status_reason is None and bus.on(OPS) == []


class FailingOpsBus(FakeBus):
    async def publish(self, stream: str, event) -> str:
        if stream == OPS:
            raise ConnectionError("redis down")
        return await super().publish(stream, event)


@pytest.mark.integration
async def test_transition_emits_event_once(engine, conn, fredis, http):
    await tr.upsert_source(conn, _spec("s1"), "seed")
    await conn.commit()
    bus = FakeBus()
    bad = FakeProvider(error=ProviderError("boom https://x.test/rss?apikey=SECRET"))
    ing = make(fredis, http, bad, _config("t1"), bus=bus, engine=engine)
    for _ in range(7):  # 5 failures degrade the source; the next ones do not re-emit
        await fredis.delete("cb:fake:s1:fails", "cb:fake:s1:open_until")
        await ing.handle_job(v2(["t1"]))
    events = bus.on(OPS)
    assert len(events) == 1
    ev = events[0]
    assert isinstance(ev, SourceHealthEvent)
    assert (ev.source_id, ev.old_status, ev.new_status) == ("s1", "active", "degraded")
    assert ev.at == NOW and "boom" in ev.reason and "SECRET" not in ev.reason


@pytest.mark.integration
async def test_publish_failure_is_best_effort(engine, conn, fredis, http):
    await tr.upsert_source(conn, _spec("s1"), "seed")
    await conn.commit()
    bus = FailingOpsBus()
    bad = FakeProvider(error=ProviderError("boom"))
    ing = make(fredis, http, bad, _config("t1"), bus=bus, engine=engine)
    with structlog.testing.capture_logs() as logs:
        for _ in range(5):
            await fredis.delete("cb:fake:s1:fails", "cb:fake:s1:open_until")
            await ing.handle_job(v2(["t1"]))  # never raises
    assert [e["event"] for e in logs].count("source_health_publish_failed") == 1
    status = (await conn.execute(text("select status from sources where id='s1'"))).scalar_one()
    assert status == "degraded"
    good = FakeProvider([item("https://example.com/z", "Z")])
    await make(fredis, http, good, _config("t1"), bus=bus, engine=engine).handle_job(v2(["t1"]))
    assert [r.title for r in bus.on(RAW)] == ["Z"]  # article flow untouched


def test_health_reason_hygiene():
    from newsagent.ingestor.service import MAX_ERROR_CHARS, _health_reason

    r = _health_reason(
        "degraded",
        "ProviderError('GET https://bob:hunter2@x.test/rss?apikey=SECRET\\nfailed\r\nagain')",
    )
    assert "hunter2" not in r and "bob" not in r and "SECRET" not in r
    assert "\n" not in r and "\r" not in r and "x.test/rss" in r
    assert len(_health_reason("degraded", "x" * 5000)) == MAX_ERROR_CHARS
    r2 = _health_reason("degraded", "line1\nline2\x00\ttab")
    assert r2 == "line1 line2 tab"


async def test_unknown_topic_triggers_one_rate_limited_registry_refresh(fredis, http):
    bus = FakeBus()
    provider = FakeProvider([item()])
    live = Live(_config("t1"))
    refreshes: list[float] = []
    clock = {"t": 100.0}

    async def refresh():  # the registry now sees the just-activated topic
        refreshes.append(clock["t"])
        live.cfg = _config("t1", "new")

    ing = Ingestor(
        bus,
        fredis,
        live,
        {"fake": provider},
        http,
        clock=lambda: NOW,
        refresh=refresh,
        monotonic=lambda: clock["t"],
    )
    await ing.handle_job(v2(["new"]))
    assert refreshes == [100.0]
    assert [c[0] for c in provider.calls] == ["new"]  # served, not dropped

    # still unknown after a refresh (a deleted topic): dropped, and no refresh storm
    await ing.handle_job(v2(["gone"]))
    await ing.handle_job(v2(["gone"]))
    assert refreshes == [100.0] and len(provider.calls) == 1
    clock["t"] += 5.0
    await ing.handle_job(v2(["gone"]))
    assert refreshes == [100.0, 105.0] and len(provider.calls) == 1

    # known topics never refresh
    clock["t"] += 60
    await ing.handle_job(v2(["t1"]))
    assert len(refreshes) == 2


async def test_refresh_failure_still_drops_unknown_topic(fredis, http):
    provider = FakeProvider([item()])

    async def refresh():
        raise RuntimeError("db down")

    ing = Ingestor(
        FakeBus(), fredis, Live(_config("t1")), {"fake": provider}, http, refresh=refresh
    )
    await ing.handle_job(v2(["new", "t1"]))
    assert [c[0] for c in provider.calls] == ["t1"]
