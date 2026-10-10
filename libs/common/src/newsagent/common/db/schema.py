"""SQLAlchemy Core tables (spec section 7). Rows are append-only: never UPDATE."""

from sqlalchemy import (
    Boolean,
    Column,
    Index,
    MetaData,
    PrimaryKeyConstraint,
    Table,
    Text,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, REAL, TIMESTAMP

metadata = MetaData()

_Ts = TIMESTAMP(timezone=True)

articles = Table(
    "articles",
    metadata,
    Column("article_id", Text, primary_key=True),
    Column("url", Text, nullable=False),
    Column("source_domain", Text, nullable=False),
    Column("provider", Text, nullable=False),
    Column("title", Text, nullable=False),
    Column("summary", Text),
    Column("published_at", _Ts),
    Column("ingested_at", _Ts, nullable=False),
    Column("provider_payload", JSONB, nullable=False),
    Index("ix_articles_ingested_at", "ingested_at"),
)

article_topics = Table(
    "article_topics",
    metadata,
    Column("article_id", Text, nullable=False),
    Column("topic_id", Text, nullable=False),
    Column("linked_at", _Ts, nullable=False),  # point-in-time visibility of the link
    PrimaryKeyConstraint("article_id", "topic_id"),
    Index("ix_article_topics_topic_id", "topic_id"),
)

clusters = Table(
    "clusters",
    metadata,
    Column("cluster_id", Text, nullable=False),
    Column("article_id", Text, primary_key=True),
    Column("is_canonical", Boolean, nullable=False),
    Column("first_seen_at", _Ts, nullable=False),
)

enrichments = Table(
    "enrichments",
    metadata,
    Column("article_id", Text, nullable=False),
    Column("enrichment_version", Text, nullable=False),
    Column("enriched_at", _Ts, nullable=False),
    Column("lang", Text),
    Column("body_text", Text),
    Column("entities", JSONB),
    Column("relevance", JSONB),
    Column("sentiment", REAL),
    PrimaryKeyConstraint("article_id", "enrichment_version"),
    Index("ix_enrichments_enriched_at", "enriched_at"),
    Index("ix_enrichments_entities", "entities", postgresql_using="gin"),
)

sink_deliveries = Table(
    "sink_deliveries",
    metadata,
    Column("sink", Text, nullable=False),
    Column("target_id", Text, nullable=False),
    Column("tenant", Text, nullable=False),
    Column("delivered_at", _Ts, server_default=text("now()")),
    Column("status", Text),
    Column("detail", JSONB),
    PrimaryKeyConstraint("sink", "target_id", "tenant"),
)
