"""topic manager: users, topics, profiles, source catalog, reports, feedback

Revision ID: 0002
Revises: 0001
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql as pg

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

TS = sa.TIMESTAMP(timezone=True)
UUID = pg.UUID(as_uuid=True)


def upgrade() -> None:
    op.add_column("article_topics", sa.Column("profile_version", sa.Integer))

    op.create_table(
        "users",
        sa.Column("id", UUID, primary_key=True),
        sa.Column("email", sa.Text, unique=True),
        sa.Column("display_name", sa.Text),
        sa.Column("role", sa.Text, nullable=False, server_default=sa.text("'user'")),
        sa.Column("max_active_topics", sa.Integer, nullable=False, server_default=sa.text("20")),
        sa.Column(
            "llm_daily_budget_usd", sa.Numeric, nullable=False, server_default=sa.text("2.0")
        ),
        sa.Column("created_at", TS, nullable=False),
    )
    op.create_table(
        "api_keys",
        sa.Column("id", UUID, primary_key=True),
        sa.Column("user_id", UUID, nullable=False),
        sa.Column("prefix", sa.Text, nullable=False),
        sa.Column("key_hash", sa.Text, nullable=False, unique=True),
        sa.Column("created_at", TS, nullable=False),
        sa.Column("revoked_at", TS),
    )
    op.create_table(
        "user_channels",
        sa.Column("user_id", UUID, nullable=False),
        sa.Column("kind", sa.Text, nullable=False),
        sa.Column("address", sa.Text, nullable=False),
        sa.Column("verified", sa.Boolean, nullable=False, server_default=sa.text("false")),
        sa.PrimaryKeyConstraint("user_id", "kind", "address"),
    )
    op.create_table(
        "topics",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("owner_id", UUID, nullable=False),
        sa.Column("subject", sa.Text, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("report_every", sa.Text, nullable=False),
        sa.Column("report_tz", sa.Text, nullable=False, server_default=sa.text("'Europe/Rome'")),
        sa.Column(
            "send_empty_reports", sa.Boolean, nullable=False, server_default=sa.text("false")
        ),
        sa.Column("alerts_enabled", sa.Boolean, nullable=False, server_default=sa.text("false")),
        sa.Column("alert_threshold", pg.REAL, nullable=False, server_default=sa.text("0.85")),
        sa.Column("report_min_relevance", pg.REAL, nullable=False, server_default=sa.text("0.6")),
        sa.Column("active_profile_version", sa.Integer),
        sa.Column("fetch_every_s", sa.Integer, nullable=False),
        sa.Column("next_query_fetch_at", TS),
        sa.Column("next_report_at", TS),
        sa.Column("last_report_window_end", TS),
        sa.Column("created_at", TS, nullable=False),
        sa.Column("updated_at", TS, nullable=False),
    )
    op.create_index(
        "ix_topics_status_next_query_fetch_at", "topics", ["status", "next_query_fetch_at"]
    )
    op.create_index("ix_topics_status_next_report_at", "topics", ["status", "next_report_at"])

    op.create_table(
        "topic_profiles",
        sa.Column("topic_id", sa.Text, nullable=False),
        sa.Column("version", sa.Integer, nullable=False),
        sa.Column("profile", pg.JSONB, nullable=False),
        sa.Column("description", sa.Text, nullable=False),
        sa.Column("rationale", sa.Text),
        sa.Column("created_by", sa.Text, nullable=False),
        sa.Column("validation", pg.JSONB, nullable=False),
        sa.Column("created_at", TS, nullable=False),
        sa.PrimaryKeyConstraint("topic_id", "version"),
    )

    op.create_table(
        "sources",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("name", sa.Text, nullable=False),
        sa.Column("domain", sa.Text, nullable=False),
        sa.Column("family", sa.Text, nullable=False),
        sa.Column("authority", sa.Text, nullable=False),
        sa.Column("access", sa.Text, nullable=False),
        sa.Column("provider", sa.Text, nullable=False),
        sa.Column("config", pg.JSONB, nullable=False),
        sa.Column("languages", pg.ARRAY(sa.Text), nullable=False),
        sa.Column("tags", pg.ARRAY(sa.Text), nullable=False),
        sa.Column("min_interval_s", sa.Integer, nullable=False),
        sa.Column("status", sa.Text, nullable=False, server_default=sa.text("'active'")),
        sa.Column("created_by", sa.Text, nullable=False),
        sa.Column("next_fetch_at", TS),
        sa.Column("last_success_at", TS),
        sa.Column("last_nonempty_at", TS),
        sa.Column("consecutive_failures", sa.Integer, nullable=False, server_default=sa.text("0")),
        sa.Column("created_at", TS, nullable=False),
    )
    op.create_index("ix_sources_status_next_fetch_at", "sources", ["status", "next_fetch_at"])

    op.create_table(
        "topic_sources",
        sa.Column("topic_id", sa.Text, nullable=False),
        sa.Column("source_id", sa.Text, nullable=False),
        sa.Column("profile_version", sa.Integer, nullable=False),
        sa.PrimaryKeyConstraint("topic_id", "source_id", "profile_version"),
    )
    op.create_index("ix_topic_sources_source_id", "topic_sources", ["source_id"])

    op.create_table(
        "source_fetches",
        sa.Column("source_id", sa.Text),
        sa.Column("started_at", TS),
        sa.Column("finished_at", TS),
        sa.Column("status", sa.Text),
        sa.Column("n_items", sa.Integer),
        sa.Column("error", sa.Text),
    )
    op.create_table(
        "topic_runs",
        sa.Column("topic_id", sa.Text),
        sa.Column("kind", sa.Text),
        sa.Column("started_at", TS),
        sa.Column("finished_at", TS),
        sa.Column("status", sa.Text),
        sa.Column("stats", pg.JSONB),
    )

    op.create_table(
        "reports",
        sa.Column("id", UUID, primary_key=True),
        sa.Column("topic_id", sa.Text, nullable=False),
        sa.Column("owner_id", UUID, nullable=False),
        sa.Column("window_start", TS, nullable=False),
        sa.Column("window_end", TS, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("n_items", sa.Integer, nullable=False),
        sa.Column("summary", sa.Text),
        sa.Column("content_md", sa.Text),
        sa.Column("content_html", sa.Text),
        sa.Column("created_at", TS, nullable=False),
        sa.UniqueConstraint("topic_id", "window_end", name="uq_reports_topic_id_window_end"),
    )
    op.create_index(
        "ix_reports_topic_id_window_end", "reports", ["topic_id", sa.text("window_end DESC")]
    )

    op.create_table(
        "report_items",
        sa.Column("report_id", UUID, nullable=False),
        sa.Column("rank", sa.Integer, nullable=False),
        sa.Column("article_id", sa.Text, nullable=False),
        sa.Column("score", pg.REAL),
        sa.Column("section", sa.Text),
        sa.PrimaryKeyConstraint("report_id", "rank"),
    )

    op.create_table(
        "feedback",
        sa.Column("user_id", UUID, nullable=False),
        sa.Column("topic_id", sa.Text, nullable=False),
        sa.Column("article_id", sa.Text, nullable=False),
        sa.Column("vote", sa.SmallInteger, nullable=False),
        sa.Column("source", sa.Text, nullable=False),
        sa.Column("created_at", TS, nullable=False),
        sa.PrimaryKeyConstraint("user_id", "topic_id", "article_id"),
        sa.CheckConstraint("vote in (-1, 1)", name="ck_feedback_vote"),
    )
    op.create_index("ix_feedback_topic_id", "feedback", ["topic_id"])


def downgrade() -> None:
    op.drop_index("ix_feedback_topic_id", table_name="feedback")
    op.drop_table("feedback")
    op.drop_table("report_items")
    op.drop_index("ix_reports_topic_id_window_end", table_name="reports")
    op.drop_table("reports")
    op.drop_table("topic_runs")
    op.drop_table("source_fetches")
    op.drop_index("ix_topic_sources_source_id", table_name="topic_sources")
    op.drop_table("topic_sources")
    op.drop_index("ix_sources_status_next_fetch_at", table_name="sources")
    op.drop_table("sources")
    op.drop_table("topic_profiles")
    op.drop_index("ix_topics_status_next_report_at", table_name="topics")
    op.drop_index("ix_topics_status_next_query_fetch_at", table_name="topics")
    op.drop_table("topics")
    op.drop_table("user_channels")
    op.drop_table("api_keys")
    op.drop_table("users")
    op.drop_column("article_topics", "profile_version")
