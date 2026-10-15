"""SQLAlchemy Core tables (spec section 7). Rows are append-only: never UPDATE."""

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Column,
    Index,
    Integer,
    MetaData,
    Numeric,
    PrimaryKeyConstraint,
    SmallInteger,
    Table,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, REAL, TIMESTAMP, UUID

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
    Column("profile_version", Integer),  # topic profile version that found/linked the article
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


# --------------------------------------------------------------------- Topic Manager (0002)

users = Table(
    "users",
    metadata,
    Column("id", UUID(as_uuid=True), primary_key=True),
    Column("email", Text, unique=True),
    Column("display_name", Text),
    Column("role", Text, nullable=False, server_default=text("'user'")),
    Column("max_active_topics", Integer, nullable=False, server_default=text("20")),
    Column("llm_daily_budget_usd", Numeric, nullable=False, server_default=text("2.0")),
    Column("created_at", _Ts, nullable=False),
)

api_keys = Table(
    "api_keys",
    metadata,
    Column("id", UUID(as_uuid=True), primary_key=True),
    Column("user_id", UUID(as_uuid=True), nullable=False),
    Column("prefix", Text, nullable=False),
    Column("key_hash", Text, nullable=False, unique=True),
    Column("created_at", _Ts, nullable=False),
    Column("revoked_at", _Ts),
)

user_channels = Table(
    "user_channels",
    metadata,
    Column("user_id", UUID(as_uuid=True), nullable=False),
    Column("kind", Text, nullable=False),
    Column("address", Text, nullable=False),
    Column("verified", Boolean, nullable=False, server_default=text("false")),
    PrimaryKeyConstraint("user_id", "kind", "address"),
)

topics = Table(
    "topics",
    metadata,
    Column("id", Text, primary_key=True),
    Column("owner_id", UUID(as_uuid=True), nullable=False),
    Column("subject", Text, nullable=False),
    Column("status", Text, nullable=False),
    Column("status_reason", Text),  # why the topic is in `error` (0003)
    Column("report_every", Text, nullable=False),
    Column("report_tz", Text, nullable=False, server_default=text("'Europe/Rome'")),
    Column("send_empty_reports", Boolean, nullable=False, server_default=text("false")),
    Column("alerts_enabled", Boolean, nullable=False, server_default=text("false")),
    Column("alert_threshold", REAL, nullable=False, server_default=text("0.85")),
    Column("report_min_relevance", REAL, nullable=False, server_default=text("0.6")),
    Column("active_profile_version", Integer),
    Column("fetch_every_s", Integer, nullable=False),
    Column("next_query_fetch_at", _Ts),
    Column("next_report_at", _Ts),
    Column("last_report_window_end", _Ts),
    Column("created_at", _Ts, nullable=False),
    Column("updated_at", _Ts, nullable=False),
    Index("ix_topics_status_next_query_fetch_at", "status", "next_query_fetch_at"),
    Index("ix_topics_status_next_report_at", "status", "next_report_at"),
)

topic_profiles = Table(
    "topic_profiles",
    metadata,
    Column("topic_id", Text, nullable=False),
    Column("version", Integer, nullable=False),
    Column("profile", JSONB, nullable=False),
    Column("description", Text, nullable=False),
    Column("rationale", Text),
    Column("created_by", Text, nullable=False),
    Column("validation", JSONB, nullable=False),
    Column("created_at", _Ts, nullable=False),
    PrimaryKeyConstraint("topic_id", "version"),
)

sources = Table(
    "sources",
    metadata,
    Column("id", Text, primary_key=True),
    Column("name", Text, nullable=False),
    Column("domain", Text, nullable=False),
    Column("family", Text, nullable=False),
    Column("authority", Text, nullable=False),
    Column("access", Text, nullable=False),
    Column("provider", Text, nullable=False),
    Column("config", JSONB, nullable=False),
    Column("languages", ARRAY(Text), nullable=False),
    Column("tags", ARRAY(Text), nullable=False),
    Column("min_interval_s", Integer, nullable=False),
    Column("status", Text, nullable=False, server_default=text("'active'")),
    Column("status_reason", Text),  # why the source was disabled automatically (0003)
    Column("created_by", Text, nullable=False),
    Column("next_fetch_at", _Ts),
    Column("last_success_at", _Ts),
    Column("last_nonempty_at", _Ts),
    Column("consecutive_failures", Integer, nullable=False, server_default=text("0")),
    Column("created_at", _Ts, nullable=False),
    Index("ix_sources_status_next_fetch_at", "status", "next_fetch_at"),
)

topic_sources = Table(
    "topic_sources",
    metadata,
    Column("topic_id", Text, nullable=False),
    Column("source_id", Text, nullable=False),
    Column("profile_version", Integer, nullable=False),
    PrimaryKeyConstraint("topic_id", "source_id", "profile_version"),
    Index("ix_topic_sources_source_id", "source_id"),
)

source_fetches = Table(
    "source_fetches",
    metadata,
    Column("source_id", Text),
    Column("started_at", _Ts),
    Column("finished_at", _Ts),
    Column("status", Text),
    Column("n_items", Integer),
    Column("error", Text),
)

topic_runs = Table(
    "topic_runs",
    metadata,
    Column("topic_id", Text),
    Column("kind", Text),
    Column("started_at", _Ts),
    Column("finished_at", _Ts),
    Column("status", Text),
    Column("stats", JSONB),
)

reports = Table(
    "reports",
    metadata,
    Column("id", UUID(as_uuid=True), primary_key=True),
    Column("topic_id", Text, nullable=False),
    Column("owner_id", UUID(as_uuid=True), nullable=False),
    Column("window_start", _Ts, nullable=False),
    Column("window_end", _Ts, nullable=False),
    Column("status", Text, nullable=False),
    Column("n_items", Integer, nullable=False),
    Column("summary", Text),
    Column("content_md", Text),
    Column("content_html", Text),
    Column("created_at", _Ts, nullable=False),
    UniqueConstraint("topic_id", "window_end", name="uq_reports_topic_id_window_end"),
    Index("ix_reports_topic_id_window_end", "topic_id", text("window_end DESC")),
)

report_items = Table(
    "report_items",
    metadata,
    Column("report_id", UUID(as_uuid=True), nullable=False),
    Column("rank", Integer, nullable=False),
    Column("article_id", Text, nullable=False),
    Column("score", REAL),
    Column("section", Text),
    PrimaryKeyConstraint("report_id", "rank"),
)

feedback = Table(
    "feedback",
    metadata,
    Column("user_id", UUID(as_uuid=True), nullable=False),
    Column("topic_id", Text, nullable=False),
    Column("article_id", Text, nullable=False),
    Column("vote", SmallInteger, nullable=False),
    Column("source", Text, nullable=False),
    Column("created_at", _Ts, nullable=False),
    PrimaryKeyConstraint("user_id", "topic_id", "article_id"),
    CheckConstraint("vote in (-1, 1)", name="ck_feedback_vote"),
    Index("ix_feedback_topic_id", "topic_id"),
)
