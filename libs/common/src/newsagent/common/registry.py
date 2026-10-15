"""DB-backed topic registry: the all-tenants, read-only view services use for topic config.

The snapshot is rebuilt from the database on `refresh()` and swapped in with a single
assignment, so `current()` never exposes a partially built config. Instances stay in sync
through `news.topics` events (XREAD from "$") and a periodic reload that recovers missed events.
"""

import asyncio
import contextlib
import hashlib
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID

import structlog
from newsagent.common.db.schema import (
    sources,
    topic_profiles,
    topic_sources,
    topics,
    user_channels,
    users,
)
from newsagent.common.metrics import TOPICS_ACTIVE
from newsagent.contracts import streams
from newsagent.contracts.config import (
    ProviderLimit,
    TenantConfig,
    TopicConfig,
    TopicsConfig,
    load_provider_limits,
)
from newsagent.contracts.events import TopicEvent
from newsagent.contracts.topics import TopicProfile
from redis.asyncio import Redis
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

log = structlog.get_logger(__name__)

_TIER = {"aggregator": 0, "press": 1, "research": 2, "official": 3}
ALERTS_PER_HOUR = 5
LISTEN_BLOCK_MS = 5000
# The XREAD block must end before the client's socket timeout (redis-py >= 8 defaults it to 5 s),
# otherwise every idle block raises TimeoutError instead of returning no entries.
MIN_LISTEN_BLOCK_MS = 100
KINDS = ("telegram", "email")


class AddressBook(Mapping[str, str]):
    """Live view of channel name -> address for one kind (static settings + verified DB)."""

    def __init__(
        self, static: Mapping[str, str] | None, db_view: Callable[[], Mapping[str, str]]
    ) -> None:
        self._static: dict[str, str] = dict(static or {})
        self._db_view = db_view  # reads the registry's current (immutable) snapshot

    @property
    def _db(self) -> Mapping[str, str]:
        return self._db_view()

    def __getitem__(self, name: str) -> str:
        db = self._db
        if name in db:
            return db[name]
        return self._static[name]

    def __iter__(self) -> Iterator[str]:
        db, static = self._db, self._static
        yield from db
        yield from (k for k in static if k not in db)

    def __len__(self) -> int:
        return len({*self._db, *self._static})


@dataclass(frozen=True)
class _Snapshot:
    config: TopicsConfig
    owners: dict[str, str] = field(default_factory=dict)
    versions: dict[str, int] = field(default_factory=dict)
    authorities: dict[str, str] = field(default_factory=dict)
    addresses: dict[str, dict[str, str]] = field(default_factory=dict)
    alerts_enabled: frozenset[str] = frozenset()
    user_budgets: dict[str, float] = field(default_factory=dict)
    # Verified channel refs ("kind:name") of EVERY user, also those without an active topic
    # (e.g. a pending report of a paused topic is still delivered to its owner).
    channels: dict[str, list[str]] = field(default_factory=dict)


def provider_map(profile: TopicProfile, fetch_every_s: int) -> dict[str, dict[str, Any]]:
    """Search-provider plugin name -> fetch params for a profile (also used by the profiler)."""
    hours = max(1, round(fetch_every_s / 3600))
    out: dict[str, dict[str, Any]] = {}
    for name in profile.search_providers:
        if name == "google_news":
            out["rss"] = {"google_news": True, "feeds": []}
        elif name == "gdelt":
            out["gdelt"] = {"timespan": f"{hours}h"}
        elif name == "finnhub":
            out["finnhub"] = {"company_news": True}
        elif name == "scholar_query":
            out["scholar"] = {"mode": "query"}
    return out


def trusted_domains_for(profile: TopicProfile, official_domains: list[str]) -> list[str]:
    """TopicConfig.trusted_domains: profile trusted domains and tags, then the domains of the
    official catalog sources linked to the profile version (shared with the profiler)."""
    return _dedup([*profile.trusted_domains, *profile.domains, *official_domains])


def channel_name(user_id: Any, kind: str, address: str) -> str:
    """Stable channel name: a pure function of the channel, never of its position."""
    digest = hashlib.sha256(f"{kind}:{address}".encode()).hexdigest()[:6]
    return f"u{user_id.hex[:8]}{digest}"


def _dedup(values: list[str]) -> list[str]:
    return list(dict.fromkeys(values))


async def _build_snapshot(conn: AsyncConnection, limits: dict[str, ProviderLimit]) -> _Snapshot:
    # Internal all-tenants read (no owner filter on purpose): only active topics with a profile.
    rows = (
        (
            await conn.execute(
                select(
                    topics.c.id,
                    topics.c.owner_id,
                    topics.c.alert_threshold,
                    topics.c.report_min_relevance,
                    topics.c.active_profile_version,
                    topics.c.fetch_every_s,
                    topics.c.alerts_enabled,
                    topic_profiles.c.profile,
                    topic_profiles.c.description,
                )
                .select_from(
                    topics.join(
                        topic_profiles,
                        (topic_profiles.c.topic_id == topics.c.id)
                        & (topic_profiles.c.version == topics.c.active_profile_version),
                    )
                )
                .where(topics.c.status == "active")
                .order_by(topics.c.created_at, topics.c.id)
            )
        )
        .mappings()
        .all()
    )

    official: dict[tuple[str, int], list[str]] = {}
    authorities: dict[str, str] = {}
    for domain, authority in (
        await conn.execute(select(sources.c.domain, sources.c.authority))
    ).all():
        d = domain.lower()
        if _TIER.get(authority, -1) > _TIER.get(authorities.get(d, ""), -1):
            authorities[d] = authority
    src_rows = (
        await conn.execute(
            select(
                topic_sources.c.topic_id,
                topic_sources.c.profile_version,
                sources.c.domain,
                sources.c.authority,
            )
            .select_from(topic_sources.join(sources, sources.c.id == topic_sources.c.source_id))
            .order_by(topic_sources.c.topic_id, sources.c.id)
        )
    ).all()
    active_versions = {r["id"]: r["active_profile_version"] for r in rows}
    for topic_id, version, domain, authority in src_rows:
        if active_versions.get(topic_id) != version:
            continue
        domain = domain.lower()
        if authority == "official":
            official.setdefault((topic_id, version), []).append(domain)

    topic_configs: list[TopicConfig] = []
    owners: dict[str, str] = {}
    versions: dict[str, int] = {}
    alerts_on: set[str] = set()
    for r in rows:
        tid, version = r["id"], r["active_profile_version"]
        try:
            profile = TopicProfile.model_validate(r["profile"])
            owner = str(r["owner_id"])
            queries = _dedup(
                [q for lang in profile.languages for q in profile.queries.get(lang, [])]
            )
            trusted = trusted_domains_for(profile, official.get((tid, version), []))
            cfg = TopicConfig(
                id=tid,
                tenant=owner,
                description=r["description"],
                priority="normal",
                queries=queries,
                keywords_must_any=list(profile.keywords_must_any),
                entities=list(profile.entities),
                trusted_domains=trusted,
                languages=list(profile.languages),
                alert_threshold=float(r["alert_threshold"]),
                alerts_per_hour=ALERTS_PER_HOUR,
                digest_min_relevance=float(r["report_min_relevance"]),
                providers=provider_map(profile, r["fetch_every_s"]),
            )
        except Exception:
            log.exception("registry_topic_skipped", topic_id=tid)
            continue
        topic_configs.append(cfg)
        owners[tid] = owner
        versions[tid] = version
        if r["alerts_enabled"]:
            alerts_on.add(tid)

    tenant_ids = list(dict.fromkeys(owners.values()))
    channel_rows = (
        await conn.execute(
            select(
                user_channels.c.user_id,
                user_channels.c.kind,
                user_channels.c.address,
                user_channels.c.verified,
            ).order_by(user_channels.c.user_id, user_channels.c.kind, user_channels.c.address)
        )
    ).all()
    addresses: dict[str, dict[str, str]] = {k: {} for k in KINDS}
    alert_channels: dict[str, list[str]] = {}
    name_owner: dict[tuple[str, str], Any] = {}
    for user_id, kind, address, verified in channel_rows:
        if kind not in addresses or not verified:
            continue
        try:
            name = channel_name(user_id, kind, address)
            taken = addresses[kind].get(name)
            if taken is not None and taken != address:
                log.error(
                    "registry_channel_name_collision",
                    name=name,
                    kind=kind,
                    dropped_user_id=str(user_id),
                    kept_user_id=str(name_owner[(kind, name)]),
                )
                continue
            addresses[kind][name] = address
            name_owner[(kind, name)] = user_id
            alert_channels.setdefault(str(user_id), []).append(f"{kind}:{name}")
        except Exception:
            log.exception("registry_channel_skipped", user_id=str(user_id), kind=kind)

    user_budgets: dict[str, float] = {}
    owner_ids = [UUID(o) for o in dict.fromkeys(owners.values())]
    if owner_ids:
        budget_rows = await conn.execute(
            select(users.c.id, users.c.llm_daily_budget_usd).where(users.c.id.in_(owner_ids))
        )
        user_budgets = {str(uid): float(b) for uid, b in budget_rows.all() if b is not None}

    tenants = [TenantConfig(id=t, alert_channels=alert_channels.get(t, [])) for t in tenant_ids]
    config = TopicsConfig(tenants=tenants, topics=topic_configs, provider_limits=dict(limits))
    return _Snapshot(
        config,
        owners,
        versions,
        authorities,
        addresses,
        frozenset(alerts_on),
        user_budgets,
        {u: list(c) for u, c in alert_channels.items()},
    )


class TopicRegistry:
    def __init__(
        self,
        engine: AsyncEngine,
        redis: Redis,
        *,
        provider_limits: dict[str, ProviderLimit],
        reload_every_s: int = 300,
        static_addresses: Mapping[str, Mapping[str, str]] | None = None,
    ) -> None:
        self._engine = engine
        self._redis = redis
        self._limits = dict(provider_limits)
        self._reload_every_s = reload_every_s
        static = static_addresses or {}
        self._books = {
            k: AddressBook(static.get(k), lambda k=k: self._snap.addresses.get(k, {}))
            for k in KINDS
        }
        self._snap = _Snapshot(TopicsConfig(tenants=[], topics=[], provider_limits=self._limits))
        self._tasks: list[asyncio.Task[None]] = []
        self._refresh_lock = asyncio.Lock()
        self.listen_block_ms = _listen_block_ms(redis, LISTEN_BLOCK_MS)

    def current(self) -> TopicsConfig:
        return self._snap.config

    def owner_of(self, topic_id: str) -> str | None:
        return self._snap.owners.get(topic_id)

    def channels_of(self, owner: str) -> list[str] | None:
        """Verified channel refs of a user, whether or not they own an active topic; None when
        the snapshot knows neither channels nor an active topic of theirs (maybe stale)."""
        snap = self._snap
        chans = snap.channels.get(owner)
        if chans is not None:
            return list(chans)
        return [] if owner in snap.owners.values() else None

    def profile_version(self, topic_id: str) -> int | None:
        return self._snap.versions.get(topic_id)

    def alerts_enabled(self, topic_id: str) -> bool:
        """`topics.alerts_enabled` of an active topic (False when unknown)."""
        return topic_id in self._snap.alerts_enabled

    def llm_budget_usd(self, owner_id: str) -> float | None:
        """Daily LLM budget of a topic owner (`users.llm_daily_budget_usd`), None if unknown."""
        return self._snap.user_budgets.get(owner_id)

    def authority_for_domain(self, domain: str) -> str | None:
        return self._snap.authorities.get(domain.lower())

    def addresses(self, kind: str) -> AddressBook:
        try:
            return self._books[kind]
        except KeyError:
            raise ValueError(f"unknown channel kind {kind!r}") from None

    async def refresh(self) -> None:
        async with self._refresh_lock:
            async with self._engine.connect() as conn:
                snap = await _build_snapshot(conn, self._limits)
            self._snap = snap  # atomic swap
        TOPICS_ACTIVE.set(len(snap.config.topics))

    async def start(self) -> None:
        if self._tasks:
            return
        # Position the listener at "$" before loading, so no event falls between the two.
        last_id = await self._tail_id()
        await self.refresh()
        self._tasks = [
            asyncio.create_task(self._listen(last_id), name="registry-listener"),
            asyncio.create_task(self._reload_loop(), name="registry-reload"),
        ]

    async def stop(self) -> None:
        tasks, self._tasks = self._tasks, []
        for t in tasks:
            t.cancel()
        for t in tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t

    async def _tail_id(self) -> str:
        last = await self._redis.xrevrange(streams.TOPICS, count=1)
        if not last:
            return "0-0"
        msg_id = last[0][0]
        return msg_id.decode() if isinstance(msg_id, bytes) else str(msg_id)

    async def _listen(self, last_id: str) -> None:
        while True:
            try:
                try:
                    res = await self._redis.xread(
                        {streams.TOPICS: last_id}, block=self.listen_block_ms
                    )
                except RedisTimeoutError:
                    # Idle block that outlived the socket timeout (e.g. a client built with a
                    # shorter one): no entries, not an error. last_id is unchanged.
                    log.debug("registry_listener_idle_timeout")
                    continue
                if not res:
                    continue
                relevant = False
                for _stream, entries in res:
                    for msg_id, fields in entries:
                        last_id = msg_id.decode() if isinstance(msg_id, bytes) else str(msg_id)
                        relevant = relevant or _is_topic_event(fields)
                if relevant:
                    await self.refresh()
            except asyncio.CancelledError:
                raise
            except Exception:
                # A failed refresh is recovered by the periodic reload.
                log.exception("registry_listener_error")
                await asyncio.sleep(1)

    async def _reload_loop(self) -> None:
        while True:
            await asyncio.sleep(self._reload_every_s)
            try:
                await self.refresh()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("registry_reload_error")


def _listen_block_ms(redis: Any, wanted_ms: int) -> int:
    """`wanted_ms`, capped at half the client's socket timeout when one is set."""
    kwargs = getattr(getattr(redis, "connection_pool", None), "connection_kwargs", {}) or {}
    timeout_s = kwargs.get("socket_timeout")
    if isinstance(timeout_s, int | float) and timeout_s > 0:
        return max(MIN_LISTEN_BLOCK_MS, min(wanted_ms, int(timeout_s * 1000 / 2)))
    return wanted_ms


def _is_topic_event(fields: Mapping[Any, Any]) -> bool:
    raw = next((v for k, v in fields.items() if _s(k) == "data"), None)
    if raw is None:
        return False
    try:
        TopicEvent.model_validate_json(_s(raw))
    except ValueError:
        log.warning("registry_bad_topic_event")
        return False
    return True


def _s(v: Any) -> str:
    return v.decode("utf-8", "replace") if isinstance(v, bytes) else str(v)


def channels_changed_event(owner_id: Any, at: datetime) -> TopicEvent:
    """A user's notification channels changed: every registry refreshes its address book."""
    return TopicEvent(
        topic_id=None, owner_id=str(owner_id), op="channels_changed", version=None, at=at
    )


async def publish_topic_event(bus: Any, ev: TopicEvent) -> None:
    """Announce a topic change to every registry instance (broadcast via XREAD)."""
    await bus.publish(streams.TOPICS, ev)


def registry_from_settings(engine: AsyncEngine, redis: Redis, settings: Any) -> TopicRegistry:
    """The registry each service runs: provider limits from the topics file (if present, else
    the phase-1 defaults) and the static TELEGRAM_CHATS / EMAIL_RECIPIENTS address books."""
    return TopicRegistry(
        engine,
        redis,
        provider_limits=load_provider_limits(settings.topics_path),
        static_addresses={
            "telegram": settings.telegram_chats,
            "email": settings.email_recipients,
        },
    )
