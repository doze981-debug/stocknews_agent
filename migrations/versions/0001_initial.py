"""initial schema

Revision ID: 0001
Revises:
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql as pg

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

TS = sa.TIMESTAMP(timezone=True)


def upgrade() -> None:
    op.create_table(
        "articles",
        sa.Column("article_id", sa.Text, primary_key=True),
        sa.Column("url", sa.Text, nullable=False),
        sa.Column("source_domain", sa.Text, nullable=False),
        sa.Column("provider", sa.Text, nullable=False),
        sa.Column("title", sa.Text, nullable=False),
        sa.Column("summary", sa.Text),
        sa.Column("published_at", TS),
        sa.Column("ingested_at", TS, nullable=False),
        sa.Column("provider_payload", pg.JSONB, nullable=False),
    )
    op.create_index("ix_articles_ingested_at", "articles", ["ingested_at"])

    op.create_table(
        "article_topics",
        sa.Column("article_id", sa.Text, nullable=False),
        sa.Column("topic_id", sa.Text, nullable=False),
        sa.Column("linked_at", TS, nullable=False),
        sa.PrimaryKeyConstraint("article_id", "topic_id"),
    )
    op.create_index("ix_article_topics_topic_id", "article_topics", ["topic_id"])

    op.create_table(
        "clusters",
        sa.Column("cluster_id", sa.Text, nullable=False),
        sa.Column("article_id", sa.Text, primary_key=True),
        sa.Column("is_canonical", sa.Boolean, nullable=False),
        sa.Column("first_seen_at", TS, nullable=False),
    )

    op.create_table(
        "enrichments",
        sa.Column("article_id", sa.Text, nullable=False),
        sa.Column("enrichment_version", sa.Text, nullable=False),
        sa.Column("enriched_at", TS, nullable=False),
        sa.Column("lang", sa.Text),
        sa.Column("body_text", sa.Text),
        sa.Column("entities", pg.JSONB),
        sa.Column("relevance", pg.JSONB),
        sa.Column("sentiment", pg.REAL),
        sa.PrimaryKeyConstraint("article_id", "enrichment_version"),
    )
    op.create_index("ix_enrichments_enriched_at", "enrichments", ["enriched_at"])
    op.create_index("ix_enrichments_entities", "enrichments", ["entities"], postgresql_using="gin")

    op.create_table(
        "sink_deliveries",
        sa.Column("sink", sa.Text, nullable=False),
        sa.Column("target_id", sa.Text, nullable=False),
        sa.Column("tenant", sa.Text, nullable=False),
        sa.Column("delivered_at", TS, server_default=sa.text("now()")),
        sa.Column("status", sa.Text),
        sa.Column("detail", pg.JSONB),
        sa.PrimaryKeyConstraint("sink", "target_id", "tenant"),
    )


def downgrade() -> None:
    op.drop_table("sink_deliveries")
    op.drop_index("ix_enrichments_entities", table_name="enrichments")
    op.drop_index("ix_enrichments_enriched_at", table_name="enrichments")
    op.drop_table("enrichments")
    op.drop_table("clusters")
    op.drop_index("ix_article_topics_topic_id", table_name="article_topics")
    op.drop_table("article_topics")
    op.drop_index("ix_articles_ingested_at", table_name="articles")
    op.drop_table("articles")
