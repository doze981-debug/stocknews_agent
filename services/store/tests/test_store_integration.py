from datetime import UTC, datetime, timedelta

import pytest
from newsagent.contracts.events import EnrichedArticle, Entity, RawArticle, TopicLink
from newsagent.store.service import StoreService
from sqlalchemy import text

pytestmark = pytest.mark.integration

T = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def raw(aid="a1", topics=("t1",), ingested=T) -> RawArticle:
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
    )


def enriched(r, version="v1", cluster="c1", canonical=True, at=T) -> EnrichedArticle:
    return EnrichedArticle(
        raw=r,
        cluster_id=cluster,
        is_canonical=canonical,
        lang="en",
        body_text="body",
        entities=[Entity(type="ticker", value="AAPL", confidence=0.9)],
        relevance={"t1": 0.8},
        sentiment=0.25,
        enrichment_version=version,
        enriched_at=at,
    )


def payload(e) -> dict:
    return e.model_dump(mode="json")


async def count(conn, table) -> int:
    return (await conn.execute(text(f"select count(*) from {table}"))).scalar_one()


async def test_enriched_persisted(engine, conn):
    svc = StoreService(engine)
    await svc.handle_enriched(payload(enriched(raw())))
    assert await count(conn, "articles") == 1
    assert await count(conn, "article_topics") == 1
    assert await count(conn, "enrichments") == 1
    row = (
        await conn.execute(text("select cluster_id, is_canonical, first_seen_at from clusters"))
    ).one()
    assert row == ("c1", True, T)


async def test_enriched_idempotent_x3(engine, conn):
    svc = StoreService(engine)
    p = payload(enriched(raw()))
    for _ in range(3):
        await svc.handle_enriched(p)
    for table in ("articles", "article_topics", "clusters", "enrichments"):
        assert await count(conn, table) == 1, table


async def test_link_before_article_is_fine(engine, conn):
    svc = StoreService(engine)
    link = TopicLink(article_id="a1", topic_id="t2", linked_at=T + timedelta(minutes=5))
    await svc.handle_link(link.model_dump(mode="json"))
    assert await count(conn, "article_topics") == 1
    await svc.handle_enriched(payload(enriched(raw(topics=("t1",)))))
    rows = (
        await conn.execute(text("select topic_id, linked_at from article_topics order by topic_id"))
    ).all()
    assert rows == [("t1", T), ("t2", T + timedelta(minutes=5))]


async def test_profile_versions_written_and_kept(engine, conn):
    svc = StoreService(engine)
    r = raw(topics=("t1",)).model_copy(update={"profile_versions": {"t1": 2}})
    await svc.handle_enriched(payload(enriched(r)))
    link = TopicLink(article_id="a1", topic_id="t2", linked_at=T, profile_version=4)
    await svc.handle_link(link.model_dump(mode="json"))
    # A redelivered link with another version keeps the first one (COALESCE).
    await svc.handle_link(link.model_copy(update={"profile_version": 9}).model_dump(mode="json"))
    rows = (
        await conn.execute(
            text("select topic_id, profile_version from article_topics order by topic_id")
        )
    ).all()
    assert rows == [("t1", 2), ("t2", 4)]


async def test_reenrich_adds_version_keeps_cluster(engine, conn):
    svc = StoreService(engine)
    r = raw()
    await svc.handle_enriched(payload(enriched(r, version="none", cluster="c1", canonical=True)))
    await svc.handle_enriched(
        payload(
            enriched(
                r,
                version="llm=m;prompt=p",
                cluster="c9",
                canonical=False,
                at=T + timedelta(hours=1),
            )
        )
    )
    assert await count(conn, "enrichments") == 2
    assert await count(conn, "articles") == 1
    rows = (await conn.execute(text("select cluster_id, is_canonical from clusters"))).all()
    assert rows == [("c1", True)]


async def test_invalid_payload_raises(engine):
    from pydantic import ValidationError

    svc = StoreService(engine)
    with pytest.raises(ValidationError):
        await svc.handle_enriched({"bogus": 1})
    with pytest.raises(ValidationError):
        await svc.handle_link({"bogus": 1})


def test_main_importable():
    import newsagent.store.__main__ as m

    assert callable(m.main)
