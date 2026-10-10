import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from newsagent.common.db import repository as repo
from newsagent.contracts.events import EnrichedArticle, Entity, RawArticle
from sqlalchemy import text

pytestmark = pytest.mark.integration

T = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def raw(aid="a1", topics=("t1",), ingested=T, **kw) -> RawArticle:
    return RawArticle(
        article_id=aid,
        topic_ids=list(topics),
        provider="rss",
        source_domain="example.com",
        url=f"https://example.com/{aid}",
        title=f"title {aid}",
        summary=None,
        published_at=ingested - timedelta(hours=1),
        ingested_at=ingested,
        provider_payload={"k": 1},
        **kw,
    )


def enriched(r: RawArticle, version="v1", at=T, relevance=None, cluster="c1", canonical=True):
    return EnrichedArticle(
        raw=r,
        cluster_id=cluster,
        is_canonical=canonical,
        lang="en",
        body_text="body",
        entities=[Entity(type="ticker", value="AAPL", confidence=0.9)],
        relevance=relevance if relevance is not None else {"t1": 0.8},
        sentiment=0.25,
        enrichment_version=version,
        enriched_at=at,
    )


async def count(conn, table):
    return (await conn.execute(text(f"select count(*) from {table}"))).scalar_one()


async def test_insert_article_idempotent(conn):
    r = raw()
    assert [await repo.insert_article(conn, r) for _ in range(3)] == [True, False, False]
    assert await count(conn, "articles") == 1
    assert await count(conn, "article_topics") == 1


async def test_second_topic_adds_link(conn):
    await repo.insert_article(conn, raw(topics=("t1",)))
    assert await repo.insert_article(conn, raw(topics=("t1", "t2"))) is False
    await repo.add_article_topic(conn, "a1", "t3")
    await repo.add_article_topic(conn, "a1", "t3")
    assert await count(conn, "article_topics") == 3
    [view] = await repo.query_articles(conn, as_of=T + timedelta(days=1))
    assert sorted(view.topic_ids) == ["t1", "t2", "t3"]


async def test_enrichment_versions_coexist(conn):
    r = raw()
    await repo.insert_article(conn, r)
    assert await repo.insert_enrichment(conn, enriched(r, "v1")) is True
    assert await repo.insert_enrichment(conn, enriched(r, "v2", at=T + timedelta(hours=1))) is True
    assert await repo.insert_enrichment(conn, enriched(r, "v2", at=T + timedelta(hours=1))) is False
    assert await count(conn, "enrichments") == 2


async def test_as_of_excludes_future_enrichment(conn):
    r = raw()
    await repo.insert_article(conn, r)
    await repo.insert_enrichment(conn, enriched(r, at=T + timedelta(minutes=10)))
    [view] = await repo.query_articles(conn, as_of=T)
    assert view.article_id == "a1"
    assert view.enrichment_version is None and view.enriched_at is None
    assert view.relevance is None and view.sentiment is None and view.lang is None
    [view] = await repo.query_articles(conn, as_of=T + timedelta(minutes=10))
    assert view.enrichment_version == "v1" and view.relevance == {"t1": 0.8}
    assert view.entities[0].value == "AAPL"


async def test_as_of_excludes_future_ingestion(conn):
    await repo.insert_article(conn, raw("a1", ingested=T))
    await repo.insert_article(conn, raw("a2", ingested=T + timedelta(minutes=5)))
    ids = [v.article_id for v in await repo.query_articles(conn, as_of=T)]
    assert ids == ["a1"]
    ids = [v.article_id for v in await repo.query_articles(conn, as_of=T + timedelta(minutes=5))]
    assert ids == ["a2", "a1"]  # ingested_at DESC


async def test_as_of_picks_latest_visible_version(conn):
    r = raw()
    await repo.insert_article(conn, r)
    await repo.insert_enrichment(conn, enriched(r, "v1", at=T + timedelta(minutes=1)))
    await repo.insert_enrichment(conn, enriched(r, "v2", at=T + timedelta(minutes=30)))
    q = repo.query_articles
    assert (await q(conn, as_of=T + timedelta(minutes=5)))[0].enrichment_version == "v1"
    assert (await q(conn, as_of=T + timedelta(minutes=31)))[0].enrichment_version == "v2"
    pinned = await q(conn, as_of=T + timedelta(minutes=31), enrichment_version="v1")
    assert pinned[0].enrichment_version == "v1"
    early = await q(conn, as_of=T + timedelta(minutes=5), enrichment_version="v2")
    assert early[0].enrichment_version is None  # pinned version not yet visible


async def test_canonical_only_and_min_relevance(conn):
    a, b, c = raw("a1", ingested=T), raw("a2", ingested=T + timedelta(1)), raw("a3")
    for r in (a, b, c):
        await repo.insert_article(conn, r)
    await repo.insert_enrichment(conn, enriched(a, relevance={"t1": 0.9}))
    await repo.insert_enrichment(conn, enriched(b, relevance={"t1": 0.3}, canonical=False))
    await repo.insert_cluster(conn, "a1", "c1", True, T)
    await repo.insert_cluster(conn, "a2", "c1", False, T)
    await repo.insert_cluster(conn, "a2", "cX", True, T)  # ON CONFLICT DO NOTHING
    asof = T + timedelta(days=2)
    ids = lambda vs: sorted(v.article_id for v in vs)
    assert ids(await repo.query_articles(conn, as_of=asof, canonical_only=True)) == ["a1"]
    got = await repo.query_articles(conn, as_of=asof, min_relevance=("t1", 0.5))
    assert ids(got) == ["a1"]  # a2 below, a3 has no visible enrichment
    got = await repo.query_articles(conn, as_of=asof, min_relevance=("t1", 0.3))
    assert ids(got) == ["a1", "a2"]
    assert ids(await repo.query_articles(conn, as_of=asof, topic_ids=["nope"])) == []
    assert ids(await repo.query_articles(conn, as_of=asof, topic_ids=["t1"], limit=2)) == [
        "a1",
        "a2",
    ]
    assert await repo.cluster_sizes(conn, ["c1", "zz"]) == {"c1": 2}
    assert await repo.cluster_sizes(conn, []) == {}


async def test_since_until_and_limit(conn):
    for i in range(4):
        await repo.insert_article(conn, raw(f"a{i}", ingested=T + timedelta(hours=i)))
    asof = T + timedelta(days=1)
    got = await repo.query_articles(
        conn, as_of=asof, since=T + timedelta(hours=1), until=T + timedelta(hours=2)
    )
    assert [v.article_id for v in got] == ["a2", "a1"]
    got = await repo.query_articles(conn, as_of=asof, limit=1)
    assert [v.article_id for v in got] == ["a3"]


async def test_default_as_of_is_now(conn):
    await repo.insert_article(conn, raw("old", ingested=T))
    future = datetime.now(UTC) + timedelta(days=1)
    await repo.insert_article(conn, raw("fut", ingested=future))
    assert [v.article_id for v in await repo.query_articles(conn)] == ["old"]


async def test_delivery_idempotent(conn):
    assert await repo.was_delivered(conn, "tg", "a1", "acme") is False
    assert await repo.last_delivery_at(conn, "tg", "acme") is None
    await repo.record_delivery(conn, "tg", "a1", "acme", "sent", {"n": 1})
    await repo.record_delivery(conn, "tg", "a1", "acme", "sent", {"n": 2})
    assert await repo.was_delivered(conn, "tg", "a1", "acme") is True
    assert await repo.was_delivered(conn, "tg", "a1", "other") is False
    assert await count(conn, "sink_deliveries") == 1
    last = await repo.last_delivery_at(conn, "tg", "acme")
    assert last is not None and last.tzinfo is not None


async def test_migration_downgrade_upgrade(pg_url, engine):
    from conftest import _alembic

    await asyncio.to_thread(_alembic, "downgrade", "base")
    try:
        async with engine.connect() as c:
            n = (
                await c.execute(text("select count(*) from pg_tables where tablename = 'articles'"))
            ).scalar_one()
            assert n == 0
    finally:
        await asyncio.to_thread(_alembic, "upgrade", "head")
    async with engine.connect() as c:
        assert (await c.execute(text("select count(*) from articles"))).scalar_one() == 0
