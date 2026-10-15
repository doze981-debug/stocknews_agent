"""Topic Manager repository: users, topics, profiles, source catalog, reports, feedback.

All functions are async and take the connection first; none of them commits.
"""

import json
from datetime import datetime, timedelta
from typing import Any, Literal
from uuid import UUID, uuid4

from newsagent.common.db.schema import (
    api_keys,
    article_topics,
    articles,
    feedback,
    report_items,
    reports,
    source_fetches,
    sources,
    topic_profiles,
    topic_runs,
    topic_sources,
    topics,
    user_channels,
    users,
)
from newsagent.common.settings import utcnow
from newsagent.contracts.events import UtcDatetime
from newsagent.contracts.topics import SourceSpec, TopicProfile
from pydantic import BaseModel
from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncConnection

DEGRADED_AFTER_FAILURES = 5
# Topic statuses that count toward a user's `max_active_topics`.
COUNTED_STATUSES = frozenset({"profiling", "active"})
SCRAPE_STALE_AFTER = timedelta(hours=24)


class UserRow(BaseModel):
    id: UUID
    email: str | None
    display_name: str | None
    role: str
    max_active_topics: int
    llm_daily_budget_usd: float
    created_at: UtcDatetime


class TopicRow(BaseModel):
    id: str
    owner_id: UUID
    subject: str
    status: str
    status_reason: str | None = None  # why the topic is in `error`; cleared on leaving it
    report_every: str
    report_tz: str = "Europe/Rome"
    send_empty_reports: bool = False
    alerts_enabled: bool = False
    alert_threshold: float = 0.85
    report_min_relevance: float = 0.6
    active_profile_version: int | None = None
    fetch_every_s: int
    next_query_fetch_at: UtcDatetime | None = None
    next_report_at: UtcDatetime | None = None
    last_report_window_end: UtcDatetime | None = None
    created_at: UtcDatetime
    updated_at: UtcDatetime


class ProfileRow(BaseModel):
    topic_id: str
    version: int
    profile: TopicProfile
    description: str
    rationale: str | None
    created_by: str
    validation: dict[str, Any]
    created_at: UtcDatetime


class SourceRow(BaseModel):
    id: str
    name: str
    domain: str
    family: str
    authority: str
    access: str
    provider: str
    config: dict[str, Any]
    languages: list[str]
    tags: list[str]
    min_interval_s: int
    status: str
    status_reason: str | None = None  # why the source was disabled automatically
    created_by: str
    next_fetch_at: UtcDatetime | None
    last_success_at: UtcDatetime | None
    last_nonempty_at: UtcDatetime | None
    consecutive_failures: int
    created_at: UtcDatetime


class ReportRow(BaseModel):
    id: UUID
    topic_id: str
    owner_id: UUID
    window_start: UtcDatetime
    window_end: UtcDatetime
    status: str
    n_items: int
    summary: str | None = None
    content_md: str | None = None
    content_html: str | None = None
    created_at: UtcDatetime


# ------------------------------------------------------------------ users, keys, channels


async def create_user(conn: AsyncConnection, email: str, role: str = "user") -> UserRow:
    stmt = (
        pg_insert(users)
        .values(id=uuid4(), email=email, role=role, created_at=utcnow())
        .returning(*users.c)
    )
    return UserRow.model_validate(dict((await conn.execute(stmt)).mappings().one()))


async def get_user(conn: AsyncConnection, user_id: UUID) -> UserRow | None:
    row = (await conn.execute(select(*users.c).where(users.c.id == user_id))).mappings().first()
    return UserRow.model_validate(dict(row)) if row else None


async def get_user_by_email(conn: AsyncConnection, email: str) -> UserRow | None:
    row = (await conn.execute(select(*users.c).where(users.c.email == email))).mappings().first()
    return UserRow.model_validate(dict(row)) if row else None


async def get_user_by_key_hash(conn: AsyncConnection, key_hash: str) -> UserRow | None:
    stmt = (
        select(*users.c)
        .select_from(users.join(api_keys, api_keys.c.user_id == users.c.id))
        .where(api_keys.c.key_hash == key_hash, api_keys.c.revoked_at.is_(None))
    )
    row = (await conn.execute(stmt)).mappings().first()
    return UserRow.model_validate(dict(row)) if row else None


async def add_api_key(conn: AsyncConnection, user_id: UUID, prefix: str, key_hash: str) -> None:
    await conn.execute(
        pg_insert(api_keys).values(
            id=uuid4(), user_id=user_id, prefix=prefix, key_hash=key_hash, created_at=utcnow()
        )
    )


async def add_channel(
    conn: AsyncConnection, user_id: UUID, kind: str, address: str, verified: bool
) -> None:
    ins = pg_insert(user_channels).values(
        user_id=user_id, kind=kind, address=address, verified=verified
    )
    await conn.execute(
        ins.on_conflict_do_update(
            index_elements=["user_id", "kind", "address"], set_={"verified": ins.excluded.verified}
        )
    )


async def list_channels(conn: AsyncConnection, user_id: UUID) -> list[tuple[str, str]]:
    stmt = (
        select(user_channels.c.kind, user_channels.c.address)
        .where(user_channels.c.user_id == user_id)
        .order_by(user_channels.c.kind, user_channels.c.address)
    )
    return [(k, a) for k, a in (await conn.execute(stmt)).all()]


async def list_admin_channels(conn: AsyncConnection) -> list[tuple[UUID, str, str]]:
    """Verified channels `(user_id, kind, address)` of every admin user, in a stable order."""
    stmt = (
        select(user_channels.c.user_id, user_channels.c.kind, user_channels.c.address)
        .select_from(user_channels.join(users, users.c.id == user_channels.c.user_id))
        .where(users.c.role == "admin", user_channels.c.verified.is_(True))
        .order_by(user_channels.c.user_id, user_channels.c.kind, user_channels.c.address)
    )
    return [(u, k, a) for u, k, a in (await conn.execute(stmt)).all()]


async def get_admin_user(conn: AsyncConnection) -> UserRow | None:
    """The oldest admin user (target of the phase-1 `API_KEY` alias)."""
    stmt = (
        select(*users.c)
        .where(users.c.role == "admin")
        .order_by(users.c.created_at, users.c.id)
        .limit(1)
    )
    row = (await conn.execute(stmt)).mappings().first()
    return UserRow.model_validate(dict(row)) if row else None


async def lock_user(conn: AsyncConnection, user_id: UUID) -> UserRow | None:
    """`get_user` with a row lock: serialises per-user limit checks until the tx ends."""
    stmt = select(*users.c).where(users.c.id == user_id).with_for_update()
    row = (await conn.execute(stmt)).mappings().first()
    return UserRow.model_validate(dict(row)) if row else None


async def add_channel_if_absent(
    conn: AsyncConnection, user_id: UUID, kind: str, address: str, verified: bool
) -> bool:
    """Insert a channel unless it exists (never downgrades `verified`). True if inserted."""
    stmt = (
        pg_insert(user_channels)
        .values(user_id=user_id, kind=kind, address=address, verified=verified)
        .on_conflict_do_nothing(index_elements=["user_id", "kind", "address"])
        .returning(user_channels.c.user_id)
    )
    return (await conn.execute(stmt)).first() is not None


async def get_channels(conn: AsyncConnection, user_id: UUID) -> list[dict[str, Any]]:
    stmt = (
        select(user_channels.c.kind, user_channels.c.address, user_channels.c.verified)
        .where(user_channels.c.user_id == user_id)
        .order_by(user_channels.c.kind, user_channels.c.address)
    )
    return [dict(r) for r in (await conn.execute(stmt)).mappings()]


async def delete_channel(conn: AsyncConnection, user_id: UUID, kind: str, address: str) -> bool:
    result = await conn.execute(
        delete(user_channels).where(
            user_channels.c.user_id == user_id,
            user_channels.c.kind == kind,
            user_channels.c.address == address,
        )
    )
    return result.rowcount > 0


async def count_users(conn: AsyncConnection) -> int:
    return int((await conn.execute(select(func.count()).select_from(users))).scalar_one())


# ------------------------------------------------------------------ topics and profiles


async def insert_topic(conn: AsyncConnection, row: TopicRow) -> None:
    await conn.execute(pg_insert(topics).values(**row.model_dump()))


async def get_topic(
    conn: AsyncConnection, topic_id: str, *, owner_id: UUID | None
) -> TopicRow | None:
    """Topic by id; `owner_id=None` means no owner filter (admin). Deleted topics are returned.

    `owner_id` is keyword-only and required so that a forgotten owner cannot fail open.
    """
    stmt = select(*topics.c).where(topics.c.id == topic_id)
    if owner_id is not None:
        stmt = stmt.where(topics.c.owner_id == owner_id)
    row = (await conn.execute(stmt)).mappings().first()
    return TopicRow.model_validate(dict(row)) if row else None


async def lock_topic(
    conn: AsyncConnection, topic_id: str, *, owner_id: UUID | None
) -> TopicRow | None:
    """Like `get_topic`, but takes a row lock (FOR UPDATE) until the transaction ends.

    Used to re-check the status atomically before a state change (e.g. the profiler must not
    resurrect a topic deleted while its profile was being generated).
    """
    stmt = select(*topics.c).where(topics.c.id == topic_id).with_for_update()
    if owner_id is not None:
        stmt = stmt.where(topics.c.owner_id == owner_id)
    row = (await conn.execute(stmt)).mappings().first()
    return TopicRow.model_validate(dict(row)) if row else None


async def list_topics(
    conn: AsyncConnection, *, owner_id: UUID | None, statuses: set[str] | None = None
) -> list[TopicRow]:
    stmt = select(*topics.c).order_by(topics.c.created_at, topics.c.id)
    if owner_id is not None:
        stmt = stmt.where(topics.c.owner_id == owner_id)
    if statuses is not None:
        stmt = stmt.where(topics.c.status.in_(sorted(statuses)))
    return [TopicRow.model_validate(dict(r)) for r in (await conn.execute(stmt)).mappings()]


async def count_topics(conn: AsyncConnection, *, owner_id: UUID, statuses: set[str]) -> int:
    stmt = (
        select(func.count())
        .select_from(topics)
        .where(topics.c.owner_id == owner_id, topics.c.status.in_(sorted(statuses)))
    )
    return int((await conn.execute(stmt)).scalar_one())


_IMMUTABLE_TOPIC_FIELDS = frozenset({"id", "owner_id", "created_at"})


async def update_topic(conn: AsyncConnection, topic_id: str, **fields: Any) -> bool:
    """Update topic columns (and `updated_at`). False if the topic does not exist."""
    immutable = _IMMUTABLE_TOPIC_FIELDS & set(fields)
    unknown = set(fields) - set(topics.c.keys())
    if immutable or unknown:
        raise ValueError(f"cannot update topic fields: {sorted(immutable | unknown)}")
    fields.setdefault("updated_at", utcnow())
    if "status" in fields and fields["status"] != "error":
        fields.setdefault("status_reason", None)  # the reason only describes `error`
    result = await conn.execute(update(topics).where(topics.c.id == topic_id).values(**fields))
    return result.rowcount > 0


async def insert_profile(
    conn: AsyncConnection,
    topic_id: str,
    profile: TopicProfile,
    description: str,
    rationale: str | None,
    created_by: str,
    validation: dict[str, Any],
) -> int:
    """Insert the next profile version (max+1), serialised by a row lock on the topic."""
    locked = (
        await conn.execute(select(topics.c.id).where(topics.c.id == topic_id).with_for_update())
    ).first()
    if locked is None:
        raise LookupError(f"unknown topic {topic_id!r}")
    version = int(
        (
            await conn.execute(
                select(func.coalesce(func.max(topic_profiles.c.version), 0) + 1).where(
                    topic_profiles.c.topic_id == topic_id
                )
            )
        ).scalar_one()
    )
    await conn.execute(
        pg_insert(topic_profiles).values(
            topic_id=topic_id,
            version=version,
            profile=profile.model_dump(mode="json"),
            description=description,
            rationale=rationale,
            created_by=created_by,
            validation=json.loads(json.dumps(validation, default=str)),
            created_at=utcnow(),
        )
    )
    return version


async def activate_profile(
    conn: AsyncConnection, topic_id: str, version: int, source_ids: list[str]
) -> None:
    exists = (
        await conn.execute(
            select(topic_profiles.c.version).where(
                topic_profiles.c.topic_id == topic_id, topic_profiles.c.version == version
            )
        )
    ).first()
    if exists is None:
        raise LookupError(f"unknown profile {topic_id!r} v{version}")
    if source_ids:
        await conn.execute(
            pg_insert(topic_sources)
            .values(
                [
                    {"topic_id": topic_id, "source_id": s, "profile_version": version}
                    for s in dict.fromkeys(source_ids)
                ]
            )
            .on_conflict_do_nothing()
        )
    await update_topic(conn, topic_id, active_profile_version=version)


async def get_active_profile(conn: AsyncConnection, topic_id: str) -> ProfileRow | None:
    stmt = (
        select(*topic_profiles.c)
        .select_from(
            topic_profiles.join(
                topics,
                (topics.c.id == topic_profiles.c.topic_id)
                & (topics.c.active_profile_version == topic_profiles.c.version),
            )
        )
        .where(topic_profiles.c.topic_id == topic_id)
    )
    row = (await conn.execute(stmt)).mappings().first()
    return ProfileRow.model_validate(dict(row)) if row else None


# ------------------------------------------------------------------ sources


async def upsert_source(conn: AsyncConnection, spec: SourceSpec, created_by: str) -> None:
    """Insert a catalog source; on conflict refresh the catalog fields, keep health state."""
    ins = pg_insert(sources).values(
        id=spec.id,
        name=spec.name,
        domain=spec.domain,
        family=spec.family,
        authority=spec.authority,
        access=spec.access,
        provider=spec.provider,
        config=spec.config,
        languages=spec.languages,
        tags=spec.tags,
        min_interval_s=spec.min_interval_s,
        status=spec.status,
        created_by=created_by,
        created_at=utcnow(),
    )
    refreshed = (
        "name",
        "domain",
        "family",
        "authority",
        "access",
        "provider",
        "config",
        "languages",
        "tags",
        "min_interval_s",
    )
    set_ = {c: getattr(ins.excluded, c) for c in refreshed}
    if spec.status == "disabled":  # seed corrections may disable a source
        set_["status"] = "disabled"
    await conn.execute(ins.on_conflict_do_update(index_elements=["id"], set_=set_))


async def get_sources(conn: AsyncConnection, ids: list[str]) -> list[SourceRow]:
    if not ids:
        return []
    stmt = select(*sources.c).where(sources.c.id.in_(ids)).order_by(sources.c.id)
    return [SourceRow.model_validate(dict(r)) for r in (await conn.execute(stmt)).mappings()]


async def list_sources(conn: AsyncConnection, status: set[str] | None = None) -> list[SourceRow]:
    stmt = select(*sources.c).order_by(sources.c.id)
    if status is not None:
        stmt = stmt.where(sources.c.status.in_(sorted(status)))
    return [SourceRow.model_validate(dict(r)) for r in (await conn.execute(stmt)).mappings()]


_UPDATABLE_SOURCE_FIELDS = frozenset(
    {"name", "status", "min_interval_s", "config", "languages", "tags", "authority", "family"}
)


async def update_source(conn: AsyncConnection, source_id: str, **fields: Any) -> SourceRow | None:
    """Update catalog fields of a source (admin). None if the source does not exist.

    Re-enabling a source (`status='active'`) also resets its failure counter.
    """
    bad = set(fields) - _UPDATABLE_SOURCE_FIELDS
    if bad:
        raise ValueError(f"cannot update source fields: {sorted(bad)}")
    if fields.get("status") == "active":
        fields["consecutive_failures"] = 0
    if "status" in fields:
        fields["status_reason"] = None  # an admin decision replaces any automatic reason
    stmt = update(sources).where(sources.c.id == source_id).returning(*sources.c)
    if fields:
        stmt = stmt.values(**fields)
    else:
        stmt = stmt.values(id=sources.c.id)
    row = (await conn.execute(stmt)).mappings().first()
    return SourceRow.model_validate(dict(row)) if row else None


async def list_source_fetches(
    conn: AsyncConnection, source_id: str, limit: int = 10
) -> list[dict[str, Any]]:
    stmt = (
        select(
            source_fetches.c.started_at,
            source_fetches.c.finished_at,
            source_fetches.c.status,
            source_fetches.c.n_items,
            source_fetches.c.error,
        )
        .where(source_fetches.c.source_id == source_id)
        .order_by(source_fetches.c.started_at.desc())
        .limit(limit)
    )
    return [dict(r) for r in (await conn.execute(stmt)).mappings()]


def _require_aware(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name}: naive datetime not allowed (timezone-aware UTC required)")


async def record_source_fetch(
    conn: AsyncConnection,
    source_id: str,
    started_at: datetime,
    finished_at: datetime,
    status: Literal["ok", "error"],
    n_items: int,
    error: str | None,
    *,
    disable_reason: str | None = None,
) -> tuple[str, str] | None:
    """Record a fetch and apply the health rules (spec 5.6).

    Returns the status transition `(old, new)`, or None when the status did not change.

    Time is taken from `finished_at` (injectable clock). Rules: 5 consecutive failures ->
    degraded; a scrape source with no non-empty fetch for 24h -> degraded; a successful
    non-empty fetch -> active again; `disabled` is never changed. With `disable_reason`
    (e.g. a robots.txt refusal, spec 5.5) the source becomes `disabled` with that reason.
    """
    _require_aware("started_at", started_at)
    _require_aware("finished_at", finished_at)
    row = (
        (await conn.execute(select(*sources.c).where(sources.c.id == source_id).with_for_update()))
        .mappings()
        .first()
    )
    if row is None:
        raise LookupError(f"unknown source {source_id!r}")
    await conn.execute(
        pg_insert(source_fetches).values(
            source_id=source_id,
            started_at=started_at,
            finished_at=finished_at,
            status=status,
            n_items=n_items,
            error=error,
        )
    )

    ok = status == "ok"
    nonempty = ok and n_items > 0
    failures = 0 if ok else row["consecutive_failures"] + 1
    last_success = finished_at if ok else row["last_success_at"]
    last_nonempty = finished_at if nonempty else row["last_nonempty_at"]

    old_status = new_status = row["status"]
    reason = row["status_reason"]
    if new_status != "disabled" and disable_reason is not None:
        new_status, reason = "disabled", disable_reason
    elif new_status != "disabled":
        stale_since = last_nonempty if last_nonempty is not None else row["created_at"]
        scrape_stale = row["access"] == "scrape" and stale_since < finished_at - SCRAPE_STALE_AFTER
        if nonempty:
            new_status = "active"
        elif failures >= DEGRADED_AFTER_FAILURES or scrape_stale:
            new_status = "degraded"

    await conn.execute(
        update(sources)
        .where(sources.c.id == source_id)
        .values(
            status=new_status,
            status_reason=reason,
            consecutive_failures=failures,
            last_success_at=last_success,
            last_nonempty_at=last_nonempty,
        )
    )
    return (old_status, new_status) if new_status != old_status else None


# ------------------------------------------------------------------ runs, reports, feedback


async def add_topic_run(
    conn: AsyncConnection,
    topic_id: str,
    kind: str,
    started_at: datetime,
    finished_at: datetime | None,
    status: str,
    stats: dict[str, Any],
) -> None:
    await conn.execute(
        pg_insert(topic_runs).values(
            topic_id=topic_id,
            kind=kind,
            started_at=started_at,
            finished_at=finished_at,
            status=status,
            stats=stats,
        )
    )


async def insert_report(
    conn: AsyncConnection, row: ReportRow, items: list[tuple[int, str, float, str]]
) -> bool:
    """Insert a report and its items; idempotent on (topic_id, window_end).

    Items are `(rank, article_id, score, section)`. True only if the report is new.
    """
    stmt = (
        pg_insert(reports)
        .values(**row.model_dump())
        .on_conflict_do_nothing(index_elements=["topic_id", "window_end"])
        .returning(reports.c.id)
    )
    if (await conn.execute(stmt)).first() is None:
        return False
    if items:
        await conn.execute(
            pg_insert(report_items).values(
                [
                    {
                        "report_id": row.id,
                        "rank": rank,
                        "article_id": article_id,
                        "score": score,
                        "section": section,
                    }
                    for rank, article_id, score, section in items
                ]
            )
        )
    return True


async def fail_pending_reports(
    conn: AsyncConnection, topic_id: str, error: str, at: datetime
) -> int:
    """Mark the topic's `pending` reports `failed` (e.g. the topic was deleted before they were
    delivered), with a `report` topic run carrying `error`. Returns how many were failed."""
    ids = (
        await conn.execute(
            update(reports)
            .where(reports.c.topic_id == topic_id, reports.c.status == "pending")
            .values(status="failed")
            .returning(reports.c.id, reports.c.n_items)
        )
    ).all()
    for report_id, n_items in ids:
        await add_topic_run(
            conn,
            topic_id,
            "report",
            at,
            at,
            "failed",
            {"report_id": str(report_id), "n_items": n_items, "error": error},
        )
    return len(ids)


async def list_reports(conn: AsyncConnection, topic_id: str, limit: int) -> list[ReportRow]:
    stmt = (
        select(*reports.c)
        .where(reports.c.topic_id == topic_id)
        .order_by(reports.c.window_end.desc())
        .limit(limit)
    )
    return [ReportRow.model_validate(dict(r)) for r in (await conn.execute(stmt)).mappings()]


async def get_report(
    conn: AsyncConnection, report_id: UUID, *, owner_id: UUID | None
) -> ReportRow | None:
    """Report by id; `owner_id=None` means no owner filter (admin). Keyword-only on purpose."""
    stmt = select(*reports.c).where(reports.c.id == report_id)
    if owner_id is not None:
        stmt = stmt.where(reports.c.owner_id == owner_id)
    row = (await conn.execute(stmt)).mappings().first()
    return ReportRow.model_validate(dict(row)) if row else None


async def list_report_items(conn: AsyncConnection, report_id: UUID) -> list[dict[str, Any]]:
    """Items of a report in rank order, with the article url/title when still present."""
    stmt = (
        select(
            report_items.c.rank,
            report_items.c.article_id,
            report_items.c.score,
            report_items.c.section,
            articles.c.url,
            articles.c.title,
        )
        .select_from(
            report_items.outerjoin(articles, articles.c.article_id == report_items.c.article_id)
        )
        .where(report_items.c.report_id == report_id)
        .order_by(report_items.c.rank)
    )
    return [dict(r) for r in (await conn.execute(stmt)).mappings()]


async def article_linked(conn: AsyncConnection, topic_id: str, article_id: str) -> bool:
    stmt = select(article_topics.c.article_id).where(
        article_topics.c.topic_id == topic_id, article_topics.c.article_id == article_id
    )
    return (await conn.execute(stmt)).first() is not None


async def feedback_counts(conn: AsyncConnection, topic_id: str) -> dict[str, int]:
    """Votes on a topic: `{"up": n, "down": n}`."""
    stmt = (
        select(feedback.c.vote, func.count())
        .where(feedback.c.topic_id == topic_id)
        .group_by(feedback.c.vote)
    )
    counts = {int(v): int(n) for v, n in (await conn.execute(stmt)).all()}
    return {"up": counts.get(1, 0), "down": counts.get(-1, 0)}


async def upsert_feedback(
    conn: AsyncConnection,
    user_id: UUID,
    topic_id: str,
    article_id: str,
    vote: int,
    source: str,
) -> None:
    """Record a vote (-1/+1); the last vote wins."""
    ins = pg_insert(feedback).values(
        user_id=user_id,
        topic_id=topic_id,
        article_id=article_id,
        vote=vote,
        source=source,
        created_at=utcnow(),
    )
    await conn.execute(
        ins.on_conflict_do_update(
            index_elements=["user_id", "topic_id", "article_id"],
            set_={
                "vote": ins.excluded.vote,
                "source": ins.excluded.source,
                "created_at": ins.excluded.created_at,
            },
        )
    )
