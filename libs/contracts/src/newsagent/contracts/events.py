"""Event contracts exchanged over the Redis streams (JSON in the `data` field)."""

from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, HttpUrl, model_validator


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


class FetchJobV2(BaseModel):
    """Source-centric fetch job: one fetch serves every topic in `topic_ids`."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal[2] = 2
    job_id: str
    provider: str
    source_id: str | None = None
    topic_ids: list[str] = Field(min_length=1)
    params: dict[str, Any]
    requested_at: UtcDatetime


def parse_fetch_job(payload: dict[str, Any]) -> FetchJobV2:
    """Parse a v1 or v2 fetch job payload into FetchJobV2."""
    version = payload.get("schema_version", 1)
    if version == 2:
        return FetchJobV2.model_validate(payload)
    if version == 1:
        v1 = FetchJob.model_validate(payload)
        return FetchJobV2(
            job_id=v1.job_id,
            provider=v1.provider,
            source_id=None,
            topic_ids=[v1.topic_id],
            params=v1.params,
            requested_at=v1.requested_at,
        )
    raise ValueError(f"unsupported fetch job schema_version {version!r}")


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
    profile_versions: dict[str, int] = Field(default_factory=dict)  # topic_id -> profile version


class TopicLink(_Event):
    article_id: str
    topic_id: str
    linked_at: UtcDatetime
    profile_version: int | None = None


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


class SourceHealthEvent(_Event):
    """A catalog source changed health status (e.g. active -> degraded, degraded -> active)."""

    source_id: str
    old_status: str
    new_status: str
    reason: str
    at: UtcDatetime


class DeadLetter(_Event):
    stream: str
    message_id: str
    payload: dict[str, Any]
    error: str
    attempts: int
    failed_at: UtcDatetime


class TopicEvent(_Event):
    # `topic_id` is required for every op except `channels_changed`, which concerns a user's
    # notification channels (owner_id) rather than one topic.
    topic_id: str | None
    owner_id: str  # user UUID as string
    op: Literal["created", "updated", "paused", "deleted", "profile_activated", "channels_changed"]
    version: int | None
    at: UtcDatetime

    @model_validator(mode="after")
    def _topic_required(self) -> "TopicEvent":
        if self.topic_id is None and self.op != "channels_changed":
            raise ValueError(f"topic_id is required for op {self.op!r}")
        return self


class ProfileRequest(_Event):
    topic_id: str
    reason: Literal["create", "regenerate"]
    requested_at: UtcDatetime
    attempt: int = 0


class ReportRequest(_Event):
    topic_id: str
    scheduled_at: UtcDatetime
