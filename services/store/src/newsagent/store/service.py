"""Idempotent persistence: every handler is safe to re-run on redelivery."""

from typing import Any

import structlog
from newsagent.common.db import repository as repo
from newsagent.common.logging import bind_context
from newsagent.contracts.events import EnrichedArticle, TopicLink
from sqlalchemy.ext.asyncio import AsyncEngine

log = structlog.get_logger()


class StoreService:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def handle_enriched(self, payload: dict[str, Any]) -> None:
        e = EnrichedArticle.model_validate(payload)
        raw = e.raw
        bind_context(article_id=raw.article_id)
        async with self._engine.begin() as conn:
            await repo.insert_article(conn, raw)
            await repo.insert_cluster(
                conn, raw.article_id, e.cluster_id, e.is_canonical, raw.ingested_at
            )
            await repo.insert_enrichment(conn, e)
        log.info("enriched_stored", article_id=raw.article_id, version=e.enrichment_version)

    async def handle_link(self, payload: dict[str, Any]) -> None:
        link = TopicLink.model_validate(payload)
        bind_context(article_id=link.article_id)
        async with self._engine.begin() as conn:
            await repo.add_article_topic(
                conn,
                link.article_id,
                link.topic_id,
                link.linked_at,
                profile_version=link.profile_version,
            )
        log.info(
            "link_stored",
            article_id=link.article_id,
            topic_id=link.topic_id,
            profile_version=link.profile_version,
        )
