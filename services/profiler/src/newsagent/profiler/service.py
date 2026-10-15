"""Profiler: subject -> LLM draft -> deterministic validation -> feed checks -> dry-run ->
saved and activated profile (spec 4.3-4.6), with a deterministic fallback and delayed retry.
"""

import asyncio
import hashlib
import re
import time
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import feedparser
import httpx
import structlog
from newsagent.common.budget import LlmBudget
from newsagent.common.db import topics_repo as tr
from newsagent.common.db.topics_repo import ProfileRow, SourceRow, TopicRow
from newsagent.common.logging import bind_context
from newsagent.common.metrics import PROFILER_DURATION_S, PROFILES_CREATED
from newsagent.common.netguard import ResponseTooLarge, UnsafeURLError
from newsagent.common.profile_validation import normalize_domain, validate_profile
from newsagent.common.registry import (
    ALERTS_PER_HOUR,
    provider_map,
    publish_topic_event,
    trusted_domains_for,
)
from newsagent.common.settings import Settings, get_settings, utcnow
from newsagent.contracts.bus import EventBus
from newsagent.contracts.config import TopicConfig
from newsagent.contracts.events import ProfileRequest, TopicEvent
from newsagent.contracts.streams import PROFILE_REQUESTS
from newsagent.contracts.topics import (
    SourceSpec,
    TopicProfile,
    next_report_after,
    parse_report_every,
)
from newsagent.plugins.provider import SourceProvider
from newsagent.profiler.dryrun import run_dry_run
from newsagent.profiler.fallback import fallback_profile
from newsagent.profiler.llm import LlmCall, charging
from newsagent.profiler.prompt import (
    PROMPT_ID,
    load_prompt,
    parse_llm_json,
    render_prompt,
    shape_draft,
)
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

RETRY_KEY = "profile_retry"
RETRY_DELAY_S = 30 * 60
MAX_RETRY_ATTEMPTS = 3
RETRY_DRAIN_BATCH = 100
FEED_TIMEOUT_S = 10.0
FEED_MAX_BYTES = 2 * 1024 * 1024
DRY_RUN_TIMEOUT_S = 60.0
FEED_MIN_INTERVAL_S = 900  # RSS press default (spec 5.3)
MAX_NOTE_CHARS = 300

log = structlog.get_logger(__name__)


def _feed_source_id(url: str, domain: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", domain.lower()).strip("-")[:40] or "feed"
    return f"feed-{slug}-{hashlib.sha256(url.encode()).hexdigest()[:8]}"


def _parse_feed(content: bytes) -> tuple[bool, int]:
    parsed = feedparser.parse(content)
    return bool(parsed.get("version")), len(parsed.entries)


# The API publishes ProfileRequest(create) before committing the topic row (so a publish
# failure rolls the creation back). A create request for a topic not yet visible and younger
# than this is retried (not acked): the worker reaper redelivers it after its idle timeout.
CREATE_RACE_WINDOW_S = 120
CREATE_RECHECK_DELAY_S = 0.5


class TopicNotVisibleYet(Exception):
    """Transient: the topic of a fresh create request is not committed yet (retry later)."""


def _retry_superseded(req: ProfileRequest, status: str, active: ProfileRow | None) -> bool:
    """A delayed retry (attempt > 0) only exists to replace a fallback profile: once the active
    profile was made by anything else (a manual PUT, a later LLM profile) it must not be
    overwritten. A topic still in `profiling` (e.g. re-requested by the scheduler sweep) has
    no profile of its own to protect yet, so its request always runs."""
    if req.attempt <= 0 or status == "profiling" or active is None:
        return False
    return active.created_by != "fallback"


class Profiler:
    def __init__(
        self,
        engine: AsyncEngine,
        bus: EventBus,
        redis: Redis,
        http: httpx.AsyncClient,
        llm_call: LlmCall,
        providers: Mapping[str, SourceProvider],
        clock: Callable[[], datetime] = utcnow,
        *,
        settings: Settings | None = None,
        prompt_path: Path | None = None,
    ) -> None:
        self._engine = engine
        self._bus = bus
        self._redis = redis
        self._http = http
        self._llm = llm_call
        self._providers = providers
        self._clock = clock
        self.create_recheck_delay_s = CREATE_RECHECK_DELAY_S
        self._sleep = asyncio.sleep  # injectable for tests
        self._settings = settings or get_settings()
        self._prompt_path = prompt_path or self._settings.prompts_dir / f"{PROMPT_ID}.md"
        self._template: str | None = None
        self._global_budget = LlmBudget(redis, self._settings.llm_daily_budget_usd, clock)
        self.feed_timeout_s = FEED_TIMEOUT_S
        self.feed_max_bytes = FEED_MAX_BYTES
        self.dry_run_timeout_s = DRY_RUN_TIMEOUT_S

    # ------------------------------------------------------------------ drafting

    def _prompt_template(self) -> str:
        if self._template is None:
            self._template = load_prompt(self._prompt_path)
        return self._template

    async def draft(self, subject: str, catalog: list[SourceRow]) -> TopicProfile | None:
        """LLM draft validated against the contract; None on any failure."""
        try:
            prompt = render_prompt(self._prompt_template(), subject, catalog)
            content = await self._llm(prompt)
            if not content:
                return None
            data = shape_draft(parse_llm_json(content), {s.id for s in catalog})
            return TopicProfile.model_validate(data)
        except Exception as exc:  # noqa: BLE001 - any failure means "no usable draft"
            log.warning("profile_draft_invalid", error=repr(exc)[:MAX_NOTE_CHARS])
            return None

    async def _budget_ok(self, user_budget: LlmBudget | None) -> bool:
        if not await self._global_budget.allows("normal"):
            return False
        return user_budget is None or await user_budget.allows("normal")

    async def build_profile(
        self,
        subject: str,
        catalog: list[SourceRow],
        *,
        user_budget: LlmBudget | None = None,
    ) -> tuple[TopicProfile, list[str], str]:
        """(validated profile, notes, created_by): the LLM draft, else the fallback."""
        notes: list[str] = []
        catalog_ids = {s.id for s in catalog}
        drafted: TopicProfile | None = None
        if await self._budget_ok(user_budget):
            budgets = (self._global_budget,) + ((user_budget,) if user_budget else ())
            with charging(*budgets):
                drafted = await self.draft(subject, catalog)
            if drafted is None:
                notes.append("llm draft unavailable or invalid: fallback profile used")
        else:
            notes.append("llm budget exhausted: fallback profile used")
        if drafted is not None:
            try:
                profile, vnotes = validate_profile(drafted, catalog_ids)
                return profile, notes + vnotes, "profiler"
            except ValueError as exc:
                notes.append(f"llm draft rejected: {exc}"[:MAX_NOTE_CHARS])
        fallback = fallback_profile(subject)
        try:
            profile, vnotes = validate_profile(fallback, catalog_ids)
        except ValueError:  # pragma: no cover - fallback profiles are valid by construction
            log.exception("fallback_profile_invalid")
            profile, vnotes = fallback, []
        return profile, notes + vnotes, "fallback"

    # ------------------------------------------------------------------ proposed feeds

    async def _download(self, url: str) -> tuple[bytes | None, str | None]:
        try:
            async with asyncio.timeout(self.feed_timeout_s):
                async with self._http.stream("GET", url) as resp:
                    if resp.status_code >= 400:
                        return None, f"http_{resp.status_code}"
                    body = bytearray()
                    async for chunk in resp.aiter_bytes():
                        body += chunk
                        if len(body) > self.feed_max_bytes:
                            return None, "too_large"
                    return bytes(body), None
        except ResponseTooLarge:
            return None, "too_large"
        except UnsafeURLError as exc:
            return None, f"blocked:{exc.reason}"
        except (TimeoutError, httpx.TimeoutException):
            return None, "timeout"
        except httpx.InvalidURL:
            return None, "invalid_url"
        except Exception as exc:  # noqa: BLE001 - any other failure rejects the feed
            return None, f"fetch_error:{type(exc).__name__}"

    async def validate_feeds(
        self,
        urls: list[str],
        *,
        languages: list[str] | None = None,
        tags: list[str] | None = None,
    ) -> tuple[list[SourceSpec], list[tuple[str, str]]]:
        """SSRF-guarded download (10 s, 2 MB): accepted only if RSS/Atom with >= 1 entry."""
        accepted: list[SourceSpec] = []
        rejected: list[tuple[str, str]] = []
        for url in dict.fromkeys(str(u) for u in urls):
            content, reason = await self._download(url)
            if content is not None:
                try:
                    is_feed, n_entries = await asyncio.to_thread(_parse_feed, content)
                except Exception:  # noqa: BLE001
                    is_feed, n_entries = False, 0
                if not is_feed:
                    reason = "not_rss"
                elif n_entries == 0:
                    reason = "no_entries"
            domain = normalize_domain(urlsplit(url).hostname or "") if reason is None else None
            if reason is None and domain is None:
                reason = "invalid_url"
            if reason is not None:
                rejected.append((url, reason))
                continue
            assert domain is not None
            accepted.append(
                SourceSpec(
                    id=_feed_source_id(url, domain),
                    name=domain,  # never the feed's own title: it is untrusted prompt input
                    domain=domain,
                    family="press",
                    authority="press",  # never 'official' automatically (spec 4.3)
                    access="rss",
                    provider="rss",
                    config={"feeds": [url]},
                    languages=list(languages or []),
                    tags=list(tags or []),
                    min_interval_s=FEED_MIN_INTERVAL_S,
                    status="active",
                )
            )
        return accepted, rejected

    # ------------------------------------------------------------------ dry-run

    async def dry_run(self, topic_cfg: TopicConfig, sources: list[SourceRow]) -> dict[str, Any]:
        return await run_dry_run(
            topic_cfg,
            sources,
            providers=self._providers,
            http=self._http,
            redis=self._redis,
            now=self._clock(),
            cost_per_call_usd=self._settings.llm_est_cost_per_call_usd,
            timeout_s=self.dry_run_timeout_s,
        )

    # ------------------------------------------------------------------ retries

    async def _schedule_retry(self, req: ProfileRequest) -> None:
        if req.attempt >= MAX_RETRY_ATTEMPTS:
            log.warning("profile_retry_exhausted", attempts=req.attempt)
            return
        due = self._clock() + timedelta(seconds=RETRY_DELAY_S)
        nxt = ProfileRequest(
            topic_id=req.topic_id, reason="regenerate", requested_at=due, attempt=req.attempt + 1
        )
        await self._redis.zadd(RETRY_KEY, {nxt.model_dump_json(): due.timestamp()})
        log.info("profile_retry_scheduled", attempt=nxt.attempt, due=due.isoformat())

    async def drain_retries(self) -> int:
        """Publish the due delayed ProfileRequests. ZREM decides which replica publishes."""
        due = await self._redis.zrangebyscore(
            RETRY_KEY, "-inf", self._clock().timestamp(), start=0, num=RETRY_DRAIN_BATCH
        )
        n = 0
        for member in due:
            if not await self._redis.zrem(RETRY_KEY, member):
                continue  # another replica took it
            try:
                req = ProfileRequest.model_validate_json(member)
            except ValueError:
                log.error("profile_retry_malformed", member=str(member)[:200])
                continue
            await self._bus.publish(PROFILE_REQUESTS, req)
            n += 1
        return n

    # ------------------------------------------------------------------ handling

    def _topic_config(
        self, topic: TopicRow, profile: TopicProfile, sources: list[SourceRow]
    ) -> TopicConfig:
        queries = list(
            dict.fromkeys(q for lang in profile.languages for q in profile.queries.get(lang, []))
        )
        return TopicConfig(
            id=topic.id,
            tenant=str(topic.owner_id),
            description=profile.description,
            queries=queries,
            keywords_must_any=list(profile.keywords_must_any),
            entities=list(profile.entities),
            trusted_domains=trusted_domains_for(
                profile, [s.domain.lower() for s in sources if s.authority == "official"]
            ),
            languages=list(profile.languages),
            alert_threshold=topic.alert_threshold,
            alerts_per_hour=ALERTS_PER_HOUR,
            digest_min_relevance=topic.report_min_relevance,
            providers=provider_map(profile, topic.fetch_every_s),
        )

    def _next_report_at(self, topic: TopicRow, now: datetime) -> datetime | None:
        if topic.status == "active" and topic.next_report_at is not None:
            return topic.next_report_at  # regenerate: the report cadence is not reset
        try:
            return next_report_after(parse_report_every(topic.report_every), topic.report_tz, now)
        except ValueError:
            log.error("topic_schedule_invalid", report_every=topic.report_every)
            return None

    async def _mark_error(
        self, topic_id: str, req: ProfileRequest, started: datetime, error: str
    ) -> None:
        async with self._engine.begin() as conn:
            await tr.update_topic(conn, topic_id, status="error", status_reason=error)
            await tr.add_topic_run(
                conn,
                topic_id,
                "profile",
                started,
                self._clock(),
                "error",
                {"error": error, "reason": req.reason, "attempt": req.attempt},
            )
        log.error("profile_failed", error=error)

    async def _has_capacity(self, conn: AsyncConnection, topic: TopicRow) -> bool:
        owner = await tr.lock_user(conn, topic.owner_id)
        if owner is None:
            return False
        n = await tr.count_topics(conn, owner_id=topic.owner_id, statuses=set(tr.COUNTED_STATUSES))
        return n < owner.max_active_topics

    async def _skip_superseded_retry(
        self, topic_id: str, req: ProfileRequest, started: datetime, active: ProfileRow | None
    ) -> None:
        async with self._engine.begin() as conn:
            await self._record_superseded(conn, topic_id, req, started, active)

    async def _record_superseded(
        self,
        conn: AsyncConnection,
        topic_id: str,
        req: ProfileRequest,
        started: datetime,
        active: ProfileRow | None,
    ) -> None:
        version = active.version if active else None
        created_by = active.created_by if active else None
        await tr.add_topic_run(
            conn,
            topic_id,
            "profile",
            started,
            self._clock(),
            "skipped_manual",
            {"attempt": req.attempt, "active_version": version, "active_created_by": created_by},
        )
        log.info(
            "profile_retry_superseded",
            attempt=req.attempt,
            active_version=version,
            active_created_by=created_by,
        )

    async def _sources_for(
        self, profile: TopicProfile, all_sources: list[SourceRow]
    ) -> tuple[list[str], list[dict[str, str]], list[dict[str, str]]]:
        """Catalog ids to link (profile + proposed feeds), feeds accepted and rejected."""
        by_feed: dict[str, SourceRow] = {}
        for s in all_sources:
            for feed in s.config.get("feeds") or []:
                if isinstance(feed, str):
                    by_feed.setdefault(feed, s)
        ids = list(profile.source_ids)
        accepted: list[dict[str, str]] = []
        rejected: list[dict[str, str]] = []
        to_check: list[str] = []
        for url in (str(u) for u in profile.proposed_feeds):
            known = by_feed.get(url)
            if known is None:
                to_check.append(url)
            elif known.status == "active":
                ids.append(known.id)
                accepted.append({"url": url, "source_id": known.id})
            else:
                rejected.append({"url": url, "reason": f"catalog_{known.status}"})
        specs, bad = await self.validate_feeds(
            to_check, languages=list(profile.languages), tags=list(profile.domains)
        )
        rejected += [{"url": u, "reason": r} for u, r in bad]
        if specs:
            async with self._engine.begin() as conn:
                for spec in specs:
                    await tr.upsert_source(conn, spec, "profiler")
            for spec in specs:
                ids.append(spec.id)
                accepted.append({"url": spec.config["feeds"][0], "source_id": spec.id})
        return list(dict.fromkeys(ids)), accepted, rejected

    async def handle(self, payload: dict) -> None:
        """Consume one ProfileRequest. Malformed payloads raise ValidationError (-> DLQ)."""
        req = ProfileRequest.model_validate(payload)
        started_mono = time.monotonic()
        started = self._clock()
        bind_context(topic_id=req.topic_id)
        try:
            await self._handle(req, started)
        finally:
            PROFILER_DURATION_S.observe(time.monotonic() - started_mono)

    def _may_race_api_commit(self, req: ProfileRequest) -> bool:
        """A recent create request whose topic is not visible may precede the API's commit."""
        age = (self._clock() - req.requested_at).total_seconds()
        return req.reason == "create" and age < CREATE_RACE_WINDOW_S

    async def _handle(self, req: ProfileRequest, started: datetime) -> None:
        async with self._engine.connect() as conn:
            # Internal service read: the request comes from the API, which already enforced
            # ownership; the profiler acts for whoever owns the topic.
            topic = await tr.get_topic(conn, req.topic_id, owner_id=None)
            if topic is None and self._may_race_api_commit(req):
                # The API publishes the create request just before committing the topic row:
                # wait briefly and look again before giving up on this delivery.
                await self._sleep(self.create_recheck_delay_s)
                topic = await tr.get_topic(conn, req.topic_id, owner_id=None)
                if topic is None:
                    raise TopicNotVisibleYet(req.topic_id)
            if topic is None:
                log.warning("profile_request_unknown_topic")
                return
            if topic.status == "deleted":
                log.info("profile_request_topic_deleted")
                return
            user = await tr.get_user(conn, topic.owner_id)
            all_sources = await tr.list_sources(conn)
            active = await tr.get_active_profile(conn, topic.id)
        if _retry_superseded(req, topic.status, active):
            await self._skip_superseded_retry(topic.id, req, started, active)
            return
        if user is None:
            await self._mark_error(topic.id, req, started, f"owner {topic.owner_id} not found")
            return

        catalog = [s for s in all_sources if s.status == "active"]
        user_budget = LlmBudget(
            self._redis, float(user.llm_daily_budget_usd), self._clock, scope=str(user.id)
        )
        profile, notes, created_by = await self.build_profile(
            topic.subject, catalog, user_budget=user_budget
        )
        if created_by == "fallback" and active is not None:
            # Never replace an existing profile with a fallback: keep it and retry later.
            async with self._engine.begin() as conn:
                await tr.add_topic_run(
                    conn,
                    topic.id,
                    "profile",
                    started,
                    self._clock(),
                    "kept_previous",
                    {"reason": req.reason, "attempt": req.attempt, "notes": notes},
                )
            log.warning("profile_fallback_kept_previous", version=active.version)
            await self._schedule_retry(req)
            return

        if created_by == "profiler":
            source_ids, feeds_ok, feeds_bad = await self._sources_for(profile, all_sources)
        else:
            source_ids, feeds_ok, feeds_bad = list(profile.source_ids), [], []
        async with self._engine.connect() as conn:
            rows = [s for s in await tr.get_sources(conn, source_ids) if s.status == "active"]
        source_ids = [s for s in source_ids if s in {r.id for r in rows}]
        try:
            dry = await self.dry_run(self._topic_config(topic, profile, rows), rows)
        except Exception:  # an estimate must never block activation
            log.exception("dry_run_failed")
            dry = {
                "n_items": 0,
                "n_prefilter_match": 0,
                "est_items_day": 0,
                "est_llm_calls_day": 0,
                "est_llm_cost_day": 0.0,
                "warnings": ["dry_run_failed"],
                "errors": [],
            }

        validation = {
            "created_by": created_by,
            "prompt": PROMPT_ID if created_by == "profiler" else None,
            "reason": req.reason,
            "attempt": req.attempt,
            "notes": notes,
            "dry_run": dry,
            "summary": {
                "queries": profile.queries,
                "sources": [
                    {"id": r.id, "name": r.name, "family": r.family, "authority": r.authority}
                    for r in rows
                ],
                "feeds_accepted": feeds_ok,
                "feeds_rejected": feeds_bad,
                "est_items_day": dry["est_items_day"],
                "est_llm_cost_day": dry["est_llm_cost_day"],
                "warnings": dry["warnings"],
            },
        }
        await self._save(req, topic, profile, created_by, validation, source_ids, started)
        if created_by == "fallback":
            await self._schedule_retry(req)

    async def _save(
        self,
        req: ProfileRequest,
        topic: TopicRow,
        profile: TopicProfile,
        created_by: str,
        validation: dict[str, Any],
        source_ids: list[str],
        started: datetime,
    ) -> None:
        async with self._engine.begin() as conn:
            current = await tr.lock_topic(conn, topic.id, owner_id=None)
            if current is None:
                log.warning("profile_topic_vanished")
                return
            active = await tr.get_active_profile(conn, topic.id)
            if _retry_superseded(req, current.status, active):
                # A manual PUT (or a newer profile) landed while this retry was being built.
                await self._record_superseded(conn, topic.id, req, started, active)
                return
            if created_by == "fallback" and current.active_profile_version is not None:
                # A profile was activated after the handler read the topic (e.g. a concurrent
                # regenerate or a manual PUT): a fallback must never overwrite it.
                await tr.add_topic_run(
                    conn,
                    topic.id,
                    "profile",
                    started,
                    self._clock(),
                    "kept_previous",
                    {"reason": req.reason, "attempt": req.attempt, "notes": validation["notes"]},
                )
                log.warning(
                    "profile_fallback_kept_previous", version=current.active_profile_version
                )
                return
            version = await tr.insert_profile(
                conn, topic.id, profile, profile.description, None, created_by, validation
            )
            now = self._clock()
            activated = False
            if current.status == "deleted":
                outcome = "saved_topic_deleted"  # never resurrect a deleted topic
            elif current.status == "error" and not await self._has_capacity(conn, current):
                # Activating an `error` topic adds an active topic (as PUT /profile checks):
                # over the owner's limit the profile is saved and pointed at, status unchanged.
                await tr.activate_profile(conn, topic.id, version, source_ids)
                await tr.update_topic(
                    conn, topic.id, status="error", status_reason="active topic limit reached"
                )
                outcome = "saved_over_capacity"
            elif current.status == "paused":
                # Point the paused topic at the new profile so a resume uses it, but do not
                # activate it (no status change, no scheduling, no event).
                await tr.activate_profile(conn, topic.id, version, source_ids)
                outcome = "saved_topic_paused"
            else:
                await tr.activate_profile(conn, topic.id, version, source_ids)
                await tr.update_topic(
                    conn,
                    topic.id,
                    status="active",
                    next_query_fetch_at=now,
                    next_report_at=self._next_report_at(current, now),
                )
                outcome = "ok"
                activated = True
            await tr.add_topic_run(
                conn,
                topic.id,
                "profile",
                started,
                now,
                outcome,
                {
                    "version": version,
                    "created_by": created_by,
                    "reason": req.reason,
                    "attempt": req.attempt,
                    "warnings": validation["dry_run"]["warnings"],
                },
            )
        PROFILES_CREATED.labels(created_by).inc()
        if activated:
            await publish_topic_event(
                self._bus,
                TopicEvent(
                    topic_id=topic.id,
                    owner_id=str(topic.owner_id),
                    op="profile_activated",
                    version=version,
                    at=now,
                ),
            )
        log.info(
            "profile_saved",
            version=version,
            created_by=created_by,
            outcome=outcome,
            warnings=validation["dry_run"]["warnings"],
        )
