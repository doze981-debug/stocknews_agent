"""Per-topic periodic reports (spec 6.4): only new items, contiguous windows, ranked, LLM
summary, signed feedback links, delivered to the owner's verified channels.

Window: `(last_report_window_end or topic.created_at, scheduled_at − report_lag]`, never
rounded, so consecutive reports are contiguous with no gap or overlap. Each request is handled
under a per-topic advisory lock. The report row (status `pending`) and the new
`last_report_window_end` are written in ONE transaction; delivery then finalizes the status
(sent/empty/failed). A redelivered request finds the window covered and resends the report only
while it is still `pending` (at-least-once delivery, never resent once finalized).
"""

import asyncio
import re
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Protocol
from uuid import uuid4

import structlog
from jinja2 import Environment, FileSystemLoader
from newsagent.common.auth import sign_feedback
from newsagent.common.budget import LlmBudget
from newsagent.common.db import repository as repo
from newsagent.common.db import topics_repo as tr
from newsagent.common.db.schema import reports, sources
from newsagent.common.logging import bind_context
from newsagent.common.metrics import REPORT_ITEMS, REPORTS_TOTAL
from newsagent.common.notify import TELEGRAM_LIMIT, Notifier
from newsagent.common.prompt import prompt_safe
from newsagent.common.registry import TopicRegistry
from newsagent.common.settings import Settings, utcnow
from newsagent.contracts.events import ReportRequest
from newsagent.contracts.topics import parse_report_every, report_period_s
from newsagent.enricher.llm import charging
from newsagent.reporter.ranking import (
    DEFAULT_AUTHORITY,
    SECTIONS,
    score,
    section_for,
    split_for_telegram,
    validate_summary,
)
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

log = structlog.get_logger()

PROMPT_NAME = "report_v1.md"
PENDING = "pending"
TEMPLATES_DIR = Path(__file__).parent / "templates"
QUERY_LIMIT = 500
MAX_ITEMS = 25
MAX_PER_SECTION = 10
FEEDBACK_TTL = timedelta(days=30)
SUMMARY_SNIPPET = 200
SUBJECT_CHARS = 60
DEFAULT_HALF_LIFE_H = 24.0
SECTION_TITLES = {
    "official": "Fonti ufficiali",
    "research": "Ricerca",
    "press": "Stampa",
    "filing": "Filing e normativa",
}
_TIER = {"aggregator": 0, "press": 1, "research": 2, "official": 3}


class Summarizer(Protocol):
    async def summarize(self, prompt_path: Path, variables: dict[str, str]) -> str | None: ...


class Budget(Protocol):
    async def allows(self, priority: str) -> bool: ...


@dataclass
class _Item:
    article_id: str
    title: str
    url: str
    summary: str | None
    source_domain: str
    relevance: float
    score: float
    section: str
    cluster_id: str | None
    ingested_at: datetime
    n: int = 0
    n_sources: int = 1
    up_url: str | None = None
    down_url: str | None = None

    @property
    def safe_url(self) -> bool:
        return self.url.lower().startswith(("http://", "https://"))


def _environments() -> tuple[Environment, Environment]:
    loader = FileSystemLoader(str(TEMPLATES_DIR))
    md = Environment(loader=loader, autoescape=False, trim_blocks=True, lstrip_blocks=True)
    md.filters["md_text"] = md_text
    md.filters["md_url"] = md_url
    html = Environment(loader=loader, autoescape=True, trim_blocks=True, lstrip_blocks=True)
    return md, html


_MD_SPECIAL_RE = re.compile(r"([\\\[\]()])")


def md_text(value: str) -> str:
    """Escape the characters that would break a markdown link label: \\ [ ] ( )."""
    return _MD_SPECIAL_RE.sub(r"\\\1", value)


def md_url(value: str) -> str:
    """Percent-encode the characters that would end a markdown link target."""
    return value.replace(" ", "%20").replace("(", "%28").replace(")", "%29")


def _strip_www(domain: str) -> str:
    d = domain.lower()
    return d.removeprefix("www.")


class Reporter:
    def __init__(
        self,
        engine: AsyncEngine,
        registry: TopicRegistry,
        summarizer: Summarizer | None,
        budget: Budget,
        notifier: Notifier,
        settings: Settings,
        clock: Callable[[], datetime] = utcnow,
        *,
        redis: Any = None,
    ) -> None:
        """`budget` is the global LLM budget; with `redis` the owner's per-user budget
        (`users.llm_daily_budget_usd`, spec 6.5) is checked too and charged via `charging`."""
        self._engine = engine
        self._registry = registry
        self._llm = summarizer
        self._budget = budget
        self._notifier = notifier
        self._clock = clock
        self._redis = redis
        self._lag = timedelta(minutes=settings.report_lag_minutes)
        self._prompt = Path(settings.prompts_dir) / PROMPT_NAME
        if problems := settings.public_base_url_problems():  # feedback links would be dead
            raise RuntimeError("; ".join(problems))
        self._base_url = settings.public_base_url.rstrip("/")
        self._secret = settings.feedback_secret
        if not self._secret:
            if settings.env == "prod":
                raise RuntimeError("FEEDBACK_SECRET must be set when ENV=prod")
            # Dev only: reports go out without feedback links (logged once, at start).
            log.warning("feedback_links_disabled", reason="FEEDBACK_SECRET is empty (ENV=dev)")
        self._md_env, self._html_env = _environments()

    # ------------------------------------------------------------------ entry points

    async def handle(self, payload: dict) -> None:
        """Consume one ReportRequest. Malformed payloads raise ValidationError (-> DLQ).

        At-least-once delivery: the report is committed as `pending` together with the new
        `last_report_window_end`, then delivered and finalized (sent/empty/failed). If the
        process dies in between, the redelivered request finds the `pending` report of the
        last window and delivers it; a finalized report is never resent.
        """
        req = ReportRequest.model_validate(payload)
        bind_context(topic_id=req.topic_id)
        async with self._topic_lock(req.topic_id):
            state = await self._load(req.topic_id, req.scheduled_at)
            if state is None:
                return
            topic, start, end, pending = state
            if pending is not None:
                # Finalized whatever the status: its content was built while the topic was
                # active, and a paused topic must not keep it pending until a resume.
                # (Deleting a topic fails its pending report in the API, spec M2.)
                log.info("report_redeliver_pending", report_id=str(pending.id))
                await self._finalize(pending, topic)
            if topic.status != "active":
                log.info("report_skipped_inactive", topic_id=topic.id, status=topic.status)
                return
            if end <= start:
                log.info(
                    "report_window_already_covered",
                    topic_id=topic.id,
                    window_start=start.isoformat(),
                    window_end=end.isoformat(),
                )
                return
            report = await self._build(topic, start, end)
            if report is not None:
                await self._finalize(report, topic)

    async def build(self, topic_id: str, scheduled_at: datetime) -> tr.ReportRow | None:
        """Select, rank, summarize, render and persist the report as `pending` (no delivery).
        None when there is nothing to do: unknown/inactive topic or already reported window."""
        async with self._topic_lock(topic_id):
            state = await self._load(topic_id, scheduled_at)
            if state is None:
                return None
            topic, start, end, _ = state
            if topic.status != "active":
                log.info("report_skipped_inactive", topic_id=topic.id, status=topic.status)
                return None
            if end <= start:
                return None
            return await self._build(topic, start, end)

    # ------------------------------------------------------------------ build

    @asynccontextmanager
    async def _topic_lock(self, topic_id: str) -> AsyncIterator[None]:
        """Session advisory lock per topic, held for the whole build + delivery: concurrent
        duplicates of a request wait here, then see the window covered (no double LLM cost,
        no double send). A crashed holder's connection dies and releases the lock."""
        async with self._engine.connect() as conn:
            key = {"k": f"reporter:{topic_id}"}
            await conn.execute(text("SELECT pg_advisory_lock(hashtextextended(:k, 0))"), key)
            await conn.commit()
            try:
                yield
            finally:
                try:
                    await conn.execute(
                        text("SELECT pg_advisory_unlock(hashtextextended(:k, 0))"), key
                    )
                    await conn.commit()
                except BaseException:
                    # Drop the connection so the server releases the lock with the session.
                    await conn.invalidate()
                    raise

    async def _load(
        self, topic_id: str, scheduled_at: datetime
    ) -> tuple[tr.TopicRow, datetime, datetime, tr.ReportRow | None] | None:
        """Topic, window and the last window's report if still `pending` (whatever the topic's
        status: callers skip building for inactive topics); None for an unknown or deleted
        topic."""
        async with self._engine.connect() as conn:
            topic = await tr.get_topic(conn, topic_id, owner_id=None)  # internal service read
            if topic is None:
                log.warning("report_unknown_topic", topic_id=topic_id)
                return None
            if topic.status == "deleted":
                log.info("report_skipped_inactive", topic_id=topic_id, status=topic.status)
                return None
            pending = None
            if topic.last_report_window_end is not None:
                row = (
                    (
                        await conn.execute(
                            select(*reports.c).where(
                                reports.c.topic_id == topic.id,
                                reports.c.window_end == topic.last_report_window_end,
                            )
                        )
                    )
                    .mappings()
                    .first()
                )
                if row is not None and row["status"] == PENDING:
                    pending = tr.ReportRow.model_validate(dict(row))
        start = topic.last_report_window_end or topic.created_at
        return topic, start, scheduled_at - self._lag, pending

    async def _build(
        self, topic: tr.TopicRow, start: datetime, end: datetime
    ) -> tr.ReportRow | None:
        now = self._clock()
        async with self._engine.connect() as conn:
            items = await self._select(conn, topic, start, end, now)
            owner_daily = await self._owner_daily_budget(conn, topic)

        summary = await self._summary(topic, items, start, end, owner_daily)
        self._sign(items, topic, now)
        ctx = {
            "subject": topic.subject,
            "window_start": start,
            "window_end": end,
            "summary": summary,
            "sections": [
                {"key": s, "title": SECTION_TITLES[s], "items": grp}
                for s in SECTIONS
                if (grp := [i for i in items if i.section == s])
            ],
        }
        content_md = self._md_env.get_template("report.md.j2").render(**ctx)
        content_html = self._html_env.get_template("report.html.j2").render(**ctx)
        report = tr.ReportRow(
            id=uuid4(),
            topic_id=topic.id,
            owner_id=topic.owner_id,
            window_start=start,
            window_end=end,
            status=PENDING,
            n_items=len(items),
            summary=summary,
            content_md=content_md,
            content_html=content_html,
            created_at=now,
        )
        rows = [(i.n, i.article_id, i.score, i.section) for i in items]

        async with self._engine.begin() as conn:
            # Re-check under the row lock: the topic may have been paused or its window moved
            # (e.g. by an API change) while the summary was being generated.
            locked = await tr.lock_topic(conn, topic.id, owner_id=None)
            if (
                locked is None
                or locked.status != "active"
                or locked.last_report_window_end != topic.last_report_window_end
            ):
                log.info("report_superseded", topic_id=topic.id, window_end=end.isoformat())
                return None
            if not await tr.insert_report(conn, report, rows):
                log.info("report_exists", topic_id=topic.id, window_end=end.isoformat())
                return None
            await tr.update_topic(conn, topic.id, last_report_window_end=end)
        bind_context(report_id=str(report.id))
        log.info(
            "report_built",
            topic_id=topic.id,
            report_id=str(report.id),
            n_items=report.n_items,
            window_start=start.isoformat(),
            window_end=end.isoformat(),
            summary=summary is not None,
        )
        return report

    async def _select(
        self,
        conn: AsyncConnection,
        topic: tr.TopicRow,
        start: datetime,
        end: datetime,
        now: datetime,
    ) -> list[_Item]:
        views = await repo.query_articles(
            conn,
            topic_ids=[topic.id],
            since=start,
            until=end,
            as_of=now,  # enrichments that landed after window_end are visible
            canonical_only=True,
            min_relevance=(topic.id, topic.report_min_relevance),
            limit=QUERY_LIMIT,
        )
        if len(views) >= QUERY_LIMIT:
            log.warning("report_query_limit_reached", topic_id=topic.id, limit=QUERY_LIMIT)
        views = [v for v in views if v.ingested_at > start]  # (start, end]: start excluded
        if not views:
            return []
        half_life_h = self._half_life_h(topic, now)
        families = await self._families(conn, {v.source_domain for v in views})
        scored: list[_Item] = []
        for v in views:
            relevance = float((v.relevance or {}).get(topic.id, 0.0))
            authority = self._authority(v.source_domain)
            ref = v.published_at if v.published_at and v.published_at <= v.ingested_at else None
            age_h = (end - (ref or v.ingested_at)).total_seconds() / 3600
            scored.append(
                _Item(
                    article_id=v.article_id,
                    title=v.title,
                    url=v.url,
                    summary=v.summary,
                    source_domain=v.source_domain,
                    relevance=relevance,
                    score=score(relevance, authority, age_h, half_life_h),
                    section=section_for(families.get(_strip_www(v.source_domain))),
                    cluster_id=v.cluster_id,
                    ingested_at=v.ingested_at,
                )
            )
        scored.sort(key=lambda i: (-i.score, -i.ingested_at.timestamp(), i.article_id))
        per_section: dict[str, int] = {}
        chosen: list[_Item] = []
        for item in scored:
            if len(chosen) >= MAX_ITEMS:
                break
            if per_section.get(item.section, 0) >= MAX_PER_SECTION:
                continue
            per_section[item.section] = per_section.get(item.section, 0) + 1
            chosen.append(item)
        # Display order: by section, then score. `n` is the number shown and cited as [n].
        order = {s: k for k, s in enumerate(SECTIONS)}
        chosen.sort(key=lambda i: order[i.section])  # stable: keeps the score order
        sizes = await repo.cluster_sizes(
            conn, [i.cluster_id for i in chosen if i.cluster_id], as_of=now
        )
        for n, item in enumerate(chosen, start=1):
            item.n = n
            item.n_sources = sizes.get(item.cluster_id or "", 1)
        return chosen

    def _authority(self, domain: str) -> str:
        return (
            self._registry.authority_for_domain(domain)
            or self._registry.authority_for_domain(_strip_www(domain))
            or DEFAULT_AUTHORITY
        )

    @staticmethod
    async def _families(conn: AsyncConnection, domains: set[str]) -> dict[str, str]:
        """Catalog family per domain (the one of the highest-authority source)."""
        keys = sorted({_strip_www(d) for d in domains})
        rows = await conn.execute(
            select(func.lower(sources.c.domain), sources.c.family, sources.c.authority).where(
                func.lower(sources.c.domain).in_(keys + [f"www.{k}" for k in keys])
            )
        )
        best: dict[str, tuple[int, str]] = {}
        for domain, family, authority in rows.all():
            key = _strip_www(domain)
            tier = _TIER.get(authority, -1)
            if key not in best or tier > best[key][0]:
                best[key] = (tier, family)
        return {k: fam for k, (_, fam) in best.items()}

    @staticmethod
    def _half_life_h(topic: tr.TopicRow, now: datetime) -> float:
        """half_life_h = report period in hours (spec 6.4)."""
        try:
            period = report_period_s(parse_report_every(topic.report_every), topic.report_tz, now)
            return max(period / 3600, 1 / 60)
        except Exception:  # noqa: BLE001 - a corrupt schedule must not block the report
            log.warning("report_bad_schedule", topic_id=topic.id, report_every=topic.report_every)
            return DEFAULT_HALF_LIFE_H

    # ------------------------------------------------------------------ summary

    async def _owner_daily_budget(self, conn: AsyncConnection, topic: tr.TopicRow) -> float | None:
        daily = self._registry.llm_budget_usd(str(topic.owner_id))
        if daily is None:  # registry not refreshed yet: read the user row
            user = await tr.get_user(conn, topic.owner_id)
            daily = user.llm_daily_budget_usd if user is not None else None
        return daily

    async def _summary(
        self,
        topic: tr.TopicRow,
        items: list[_Item],
        start: datetime,
        end: datetime,
        owner_daily: float | None,
    ) -> str | None:
        if not items or self._llm is None:
            return None
        user_budget = None
        if self._redis is not None and owner_daily is not None:
            user_budget = LlmBudget(
                self._redis, owner_daily, self._clock, scope=str(topic.owner_id)
            )
        if not await self._budget.allows("normal"):
            log.info("report_summary_skipped_budget", topic_id=topic.id, scope="global")
            return None
        if user_budget is not None and not await user_budget.allows("normal"):
            log.info("report_summary_skipped_budget", topic_id=topic.id, scope="user")
            return None
        # format_map substitutes values verbatim, so untrusted braces need no escaping; angle
        # brackets are neutralised by prompt_safe so no value can break out of its block.
        lines = [
            f"[{i.n}] {prompt_safe(i.title)}"
            + (f" — {prompt_safe(i.summary[:SUMMARY_SNIPPET])}" if i.summary else "")
            for i in items
        ]
        variables = {
            "topic": prompt_safe(topic.subject),
            "window": f"{start:%Y-%m-%d %H:%M} – {end:%Y-%m-%d %H:%M} UTC",
            "items": "\n".join(lines),
        }
        try:
            # The summarizer charges its own (global) budget; charging() adds the owner's.
            with charging(*((user_budget,) if user_budget is not None else ())):
                text = await self._llm.summarize(self._prompt, variables)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("report_summary_failed", topic_id=topic.id)
            return None
        summary = validate_summary(text, len(items))
        if text is not None and summary is None:
            log.warning("report_summary_invalid", topic_id=topic.id)
        return summary

    # ------------------------------------------------------------------ feedback links

    def _sign(self, items: list[_Item], topic: tr.TopicRow, now: datetime) -> None:
        if not self._secret:
            return
        exp = now + FEEDBACK_TTL
        for item in items:
            try:
                up, down = (
                    sign_feedback(self._secret, topic.owner_id, topic.id, item.article_id, v, exp)
                    for v in (1, -1)
                )
            except ValueError:
                log.warning("feedback_link_unsignable", article_id=item.article_id)
                continue
            item.up_url = f"{self._base_url}/v1/feedback/t/{up}"
            item.down_url = f"{self._base_url}/v1/feedback/t/{down}"

    # ------------------------------------------------------------------ delivery

    async def _channels(self, owner: str) -> list[str]:
        """The owner's verified channels only (never another user's)."""
        for attempt in range(2):
            channels = self._registry.channels_of(owner)
            if channels is not None:
                return channels
            if attempt == 0:
                await self._registry.refresh()  # topic just activated: snapshot is stale
        return []

    async def _finalize(self, report: tr.ReportRow, topic: tr.TopicRow) -> str:
        """Deliver a `pending` report and record its final status; returns it."""
        started = self._clock()
        status, error = await self._deliver(report, topic)
        async with self._engine.begin() as conn:
            await conn.execute(
                reports.update()
                .where(reports.c.id == report.id, reports.c.status == PENDING)
                .values(status=status)
            )
            stats: dict[str, Any] = {"report_id": str(report.id), "n_items": report.n_items}
            if error:
                stats["error"] = error
            await tr.add_topic_run(conn, topic.id, "report", started, self._clock(), status, stats)
        REPORTS_TOTAL.labels(status).inc()
        REPORT_ITEMS.observe(report.n_items)
        return status

    async def _deliver(self, report: tr.ReportRow, topic: tr.TopicRow) -> tuple[str, str | None]:
        """Send the report; returns (final status, error)."""
        base = "sent" if report.n_items else "empty"
        if report.n_items == 0 and not topic.send_empty_reports:
            return base, None
        channels = await self._channels(str(topic.owner_id))
        if not channels:
            if report.n_items == 0:
                return base, None
            log.error("report_no_channels", topic_id=topic.id, report_id=str(report.id))
            return "failed", "no_verified_channels"
        subject = (
            f"[newsagent] {topic.subject[:SUBJECT_CHARS]} — {report.window_end:%Y-%m-%d %H:%M}"
        )
        md = report.content_md or ""
        delivered, failed = 0, 0
        for channel in channels:
            kind = channel.partition(":")[0]
            try:
                if kind == "email":
                    await self._notifier.send(channel, subject, md, report.content_html)
                elif kind == "telegram":
                    for chunk in split_for_telegram(md, TELEGRAM_LIMIT):
                        await self._notifier.send(channel, subject, chunk)
                else:
                    continue
                delivered += 1
            except asyncio.CancelledError:
                raise
            except Exception:
                failed += 1
                log.exception("report_delivery_failed", channel=channel, report_id=str(report.id))
        if not delivered:
            log.error("report_failed", topic_id=topic.id, report_id=str(report.id))
            return "failed", "delivery_failed" if failed else "no_verified_channels"
        log.info(
            "report_sent",
            topic_id=topic.id,
            report_id=str(report.id),
            delivered=delivered,
            failed=failed,
        )
        return base, None
