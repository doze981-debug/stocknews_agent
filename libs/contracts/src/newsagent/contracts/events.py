"""Event contracts exchanged over the Redis streams (JSON in the `data` field)."""

from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, HttpUrl


def _ensure_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("naive datetime not allowed: timezone-aware UTC required")
    return value.astimezone(UTC)


UtcDatetime = Annotated[datetime, AfterValidator(_ensure_utc)]
Unit = Annotated[float, Field(ge=0.0, le=1.0)]
Signed = Annotated[float, Field(ge=-1.0, le=1.0)]


class _Event(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal[1] = 1


class FetchJob(_Event):
    job_id: str
    topic_id: str
    provider: str
    params: dict[str, Any]
    requested_at: UtcDatetime


class RawArticle(_Event):
    article_id: str  # sha256(canonical_url)[:32]
    topic_ids: list[str]
    provider: str
    source_domain: str
    url: HttpUrl  # canonical
    title: str
    summary: str | None
    published_at: UtcDatetime | None  # declared by the source: NOT reliable
    ingested_at: UtcDatetime  # UTC, our own clock
    provider_payload: dict[str, Any]


class TopicLink(_Event):
    article_id: str
    topic_id: str
    linked_at: UtcDatetime


class Entity(_Event):
    type: Literal["ticker", "org", "person", "place", "other"]
    value: str
    confidence: Unit


class EnrichedArticle(_Event):
    raw: RawArticle
    cluster_id: str
    is_canonical: bool
    lang: str | None
    body_text: str | None
    entities: list[Entity]
    relevance: dict[str, Unit]  # topic_id -> [0,1]
    sentiment: Signed | None  # [-1,1]
    enrichment_version: str  # "llm=<model>;prompt=<id>" | "none"
    enriched_at: UtcDatetime


class AlertCandidate(_Event):
    article_id: str
    topic_id: str
    tenant: str
    title: str
    url: str
    relevance: Unit
    cluster_id: str
    enriched_at: UtcDatetime


class DeadLetter(_Event):
    stream: str
    message_id: str
    payload: dict[str, Any]
    error: str
    attempts: int
    failed_at: UtcDatetime
