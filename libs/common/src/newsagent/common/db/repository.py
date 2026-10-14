"""Postgres repository. All writes are idempotent; reads implement the point-in-time rule.

Point-in-time rule (spec section 7): a query evaluated at `as_of` sees only articles with
`ingested_at <= as_of`, and for each of them only the enrichment with `enriched_at <= as_of`
(the requested `enrichment_version`, or else the latest visible one). `published_at` is never
used for visibility. No UPDATE is ever issued on articles/enrichments.
"""

from datetime import datetime
from typing import Any

from newsagent.common.db.schema import (
    article_topics,
    articles,
    clusters,
    enrichments,
    sink_deliveries,
)
from newsagent.common.settings import utcnow
from newsagent.contracts.events import EnrichedArticle, Entity, RawArticle, UtcDatetime
from pydantic import BaseModel
from sqlalchemy import Float, and_, cast, exists, func, literal_column, select, true
from sqlalchemy import Text as SaText
from sqlalchemy.dialects.postgresql import ARRAY, aggregate_order_by
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncConnection


class ArticleView(BaseModel):
    article_id: str
    url: str
    source_domain: str
    provider: str
    title: str
    summary: str | None
    published_at: UtcDatetime | None
    ingested_at: UtcDatetime
    provider_payload: dict[str, Any]
    topic_ids: list[str]
    cluster_id: str | None
    is_canonical: bool | None
    # Enrichment fields: None when no enrichment is visible at `as_of`.
    enrichment_version: str | None
    enriched_at: UtcDatetime | None
    lang: str | None
    entities: list[Entity] | None
    relevance: dict[str, float] | None
    sentiment: float | None


def _link_stmt(links: list[tuple[str, str, datetime, int | None]]):
    """Upsert topic links; on conflict the EARLIEST linked_at wins (order-independent).

    `profile_version` keeps the existing value and only fills it when still NULL.
    """
    ins = pg_insert(article_topics).values(
        [
            {"article_id": a, "topic_id": t, "linked_at": ts, "profile_version": pv}
            for a, t, ts, pv in links
        ]
    )
    return ins.on_conflict_do_update(
        index_elements=["article_id", "topic_id"],
        set_={
            "linked_at": func.least(article_topics.c.linked_at, ins.excluded.linked_at),
            "profile_version": func.coalesce(
                article_topics.c.profile_version, ins.excluded.profile_version
            ),
        },
    )


async def insert_article(conn: AsyncConnection, raw: RawArticle) -> bool:
    """Insert the article and its topic links. True only if the articles row is new."""
    stmt = (
        pg_insert(articles)
        .values(
            article_id=raw.article_id,
            url=str(raw.url),
            source_domain=raw.source_domain,
            provider=raw.provider,
            title=raw.title,
            summary=raw.summary,
            published_at=raw.published_at,
            ingested_at=raw.ingested_at,
            provider_payload=raw.provider_payload,
        )
        .on_conflict_do_nothing(index_elements=[articles.c.article_id])
        .returning(articles.c.article_id)
    )
    inserted = (await conn.execute(stmt)).first() is not None
    if raw.topic_ids:
        await conn.execute(
            _link_stmt(
                [
                    (raw.article_id, t, raw.ingested_at, raw.profile_versions.get(t))
                    for t in raw.topic_ids
                ]
            )
        )
    return inserted


async def add_article_topic(
    conn: AsyncConnection,
    article_id: str,
    topic_id: str,
    linked_at: datetime,
    profile_version: int | None = None,
) -> None:
    """Link a topic; the earliest link wins (earliest linked_at wins)."""
    _require_aware("linked_at", linked_at)
    await conn.execute(_link_stmt([(article_id, topic_id, linked_at, profile_version)]))


async def insert_cluster(
    conn: AsyncConnection,
    article_id: str,
    cluster_id: str,
    is_canonical: bool,
    first_seen_at: datetime,
) -> None:
    await conn.execute(
        pg_insert(clusters)
        .values(
            article_id=article_id,
            cluster_id=cluster_id,
            is_canonical=is_canonical,
            first_seen_at=first_seen_at,
        )
        .on_conflict_do_nothing(index_elements=[clusters.c.article_id])
    )


async def insert_enrichment(conn: AsyncConnection, e: EnrichedArticle) -> bool:
    """Insert one (article, version) enrichment. True only if the row is new."""
    stmt = (
        pg_insert(enrichments)
        .values(
            article_id=e.raw.article_id,
            enrichment_version=e.enrichment_version,
            enriched_at=e.enriched_at,
            lang=e.lang,
            body_text=e.body_text,
            entities=[x.model_dump(mode="json") for x in e.entities],
            relevance=dict(e.relevance),
            sentiment=e.sentiment,
        )
        .on_conflict_do_nothing(index_elements=["article_id", "enrichment_version"])
        .returning(enrichments.c.article_id)
    )
    return (await conn.execute(stmt)).first() is not None


async def was_delivered(conn: AsyncConnection, sink: str, target_id: str, tenant: str) -> bool:
    stmt = select(
        exists().where(
            and_(
                sink_deliveries.c.sink == sink,
                sink_deliveries.c.target_id == target_id,
                sink_deliveries.c.tenant == tenant,
            )
        )
    )
    return bool((await conn.execute(stmt)).scalar_one())


async def record_delivery(
    conn: AsyncConnection,
    sink: str,
    target_id: str,
    tenant: str,
    status: str,
    detail: dict[str, Any],
) -> None:
    ins = pg_insert(sink_deliveries).values(
        sink=sink,
        target_id=target_id,
        tenant=tenant,
        delivered_at=utcnow(),
        status=status,
        detail=detail,
    )
    await conn.execute(
        ins.on_conflict_do_update(
            index_elements=["sink", "target_id", "tenant"],
            set_={
                "delivered_at": ins.excluded.delivered_at,
                "status": ins.excluded.status,
                "detail": ins.excluded.detail,
            },
        )
    )


async def last_delivery_at(conn: AsyncConnection, sink: str, tenant: str) -> datetime | None:
    stmt = select(func.max(sink_deliveries.c.delivered_at)).where(
        sink_deliveries.c.sink == sink, sink_deliveries.c.tenant == tenant
    )
    return (await conn.execute(stmt)).scalar_one()


async def last_delivery_detail(
    conn: AsyncConnection, sink: str, tenant: str
) -> dict[str, Any] | None:
    """`detail` of the most recent delivery for (sink, tenant), or None if there is none."""
    stmt = (
        select(sink_deliveries.c.detail)
        .where(sink_deliveries.c.sink == sink, sink_deliveries.c.tenant == tenant)
        .order_by(sink_deliveries.c.delivered_at.desc())
        .limit(1)
    )
    row = (await conn.execute(stmt)).first()
    if row is None:
        return None
    return dict(row[0] or {})


def _require_aware(name: str, value: datetime | None) -> None:
    if value is not None and (value.tzinfo is None or value.utcoffset() is None):
        raise ValueError(f"{name}: naive datetime not allowed (timezone-aware UTC required)")


async def query_articles(
    conn: AsyncConnection,
    *,
    topic_ids: list[str] | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    as_of: datetime | None = None,
    enrichment_version: str | None = None,
    canonical_only: bool = False,
    min_relevance: tuple[str, float] | None = None,
    limit: int = 100,
) -> list[ArticleView]:
    """Articles visible at `as_of` (default now), newest `ingested_at` first.

    Visibility: `ingested_at <= as_of` and, per article, the enrichment with
    `enriched_at <= as_of` (pinned to `enrichment_version` when given, else the latest
    visible). Enrichment fields are None when none is visible. `min_relevance` and
    `canonical_only` exclude articles that do not satisfy them (including those without a
    visible enrichment / cluster row).
    """
    for name, value in (("since", since), ("until", until), ("as_of", as_of)):
        _require_aware(name, value)
    as_of = as_of or utcnow()

    enr_where = [
        enrichments.c.article_id == articles.c.article_id,
        enrichments.c.enriched_at <= as_of,
    ]
    if enrichment_version is not None:
        enr_where.append(enrichments.c.enrichment_version == enrichment_version)
    enr = (
        select(
            enrichments.c.enrichment_version,
            enrichments.c.enriched_at,
            enrichments.c.lang,
            enrichments.c.entities,
            enrichments.c.relevance,
            enrichments.c.sentiment,
        )
        .where(*enr_where)
        .order_by(enrichments.c.enriched_at.desc(), enrichments.c.enrichment_version.desc())
        .limit(1)
        .lateral("enr")
    )

    topics_agg = (
        select(
            func.coalesce(
                func.array_agg(
                    aggregate_order_by(article_topics.c.topic_id, article_topics.c.topic_id)
                ),
                cast(literal_column("'{}'"), ARRAY(SaText)),
            )
        )
        .where(
            article_topics.c.article_id == articles.c.article_id,
            article_topics.c.linked_at <= as_of,
        )
        .scalar_subquery()
    )

    stmt = (
        select(
            articles.c.article_id,
            articles.c.url,
            articles.c.source_domain,
            articles.c.provider,
            articles.c.title,
            articles.c.summary,
            articles.c.published_at,
            articles.c.ingested_at,
            articles.c.provider_payload,
            topics_agg.label("topic_ids"),
            clusters.c.cluster_id,
            clusters.c.is_canonical,
            enr.c.enrichment_version,
            enr.c.enriched_at,
            enr.c.lang,
            enr.c.entities,
            enr.c.relevance,
            enr.c.sentiment,
        )
        .select_from(
            articles.outerjoin(clusters, clusters.c.article_id == articles.c.article_id).outerjoin(
                enr, true()
            )
        )
        .where(articles.c.ingested_at <= as_of)
        .order_by(articles.c.ingested_at.desc(), articles.c.article_id.asc())
        .limit(limit)
    )
    if since is not None:
        stmt = stmt.where(articles.c.ingested_at >= since)
    if until is not None:
        stmt = stmt.where(articles.c.ingested_at <= until)
    if topic_ids is not None:
        if not topic_ids:
            return []
        stmt = stmt.where(
            exists().where(
                article_topics.c.article_id == articles.c.article_id,
                article_topics.c.linked_at <= as_of,
                article_topics.c.topic_id.in_(topic_ids),
            )
        )
    if canonical_only:
        stmt = stmt.where(clusters.c.is_canonical.is_(true()))
    if min_relevance is not None:
        topic, threshold = min_relevance
        stmt = stmt.where(cast(enr.c.relevance[topic].astext, Float) >= threshold)

    rows = (await conn.execute(stmt)).mappings().all()
    return [ArticleView.model_validate(dict(r)) for r in rows]


async def cluster_sizes(
    conn: AsyncConnection, cluster_ids: list[str], as_of: datetime | None = None
) -> dict[str, int]:
    """Cluster member counts using only rows with first_seen_at <= as_of (default now)."""
    _require_aware("as_of", as_of)
    if not cluster_ids:
        return {}
    as_of = as_of or utcnow()
    stmt = (
        select(clusters.c.cluster_id, func.count())
        .where(clusters.c.cluster_id.in_(cluster_ids), clusters.c.first_seen_at <= as_of)
        .group_by(clusters.c.cluster_id)
    )
    return {cid: n for cid, n in (await conn.execute(stmt)).all()}
