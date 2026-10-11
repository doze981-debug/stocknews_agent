"""Scheduled per-tenant digest: ranked top items per topic, optional LLM summary."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

import structlog
from jinja2 import Environment, FileSystemLoader
from newsagent.common.db import repository as repo
from newsagent.common.notify import Notifier
from newsagent.common.settings import get_settings, utcnow
from newsagent.contracts.config import TopicsConfig
from sqlalchemy.ext.asyncio import AsyncEngine

log = structlog.get_logger()

SINK = "digest"
TOP_N = 10
QUERY_LIMIT = 500
DEFAULT_WINDOW = timedelta(hours=24)
PROMPT_NAME = "digest_v1.md"
TEMPLATES_DIR = Path(__file__).parent / "templates"
SUMMARY_SNIPPET = 200


class Summarizer(Protocol):
    async def summarize(self, prompt_path: Path, variables: dict[str, str]) -> str | None: ...


class Budget(Protocol):
    async def allows(self, priority: str) -> bool: ...


@dataclass
class DigestResult:
    digest_id: str
    markdown: str
    html: str
    paths: list[Path]
    n_items: int
    window_end: datetime


def _environments() -> tuple[Environment, Environment]:
    loader = FileSystemLoader(str(TEMPLATES_DIR))
    md = Environment(loader=loader, autoescape=False, trim_blocks=True, lstrip_blocks=True)
    html = Environment(loader=loader, autoescape=True, trim_blocks=True, lstrip_blocks=True)
    return md, html


class DigestBuilder:
    def __init__(
        self,
        engine: AsyncEngine,
        config: TopicsConfig,
        llm: Summarizer | None,
        budget: Budget,
        notifier: Notifier,
        output_dir: Path,
        clock: Callable[[], datetime] = utcnow,
        prompts_dir: Path | None = None,
        lag_minutes: int | None = None,
    ) -> None:
        self._engine = engine
        self._config = config
        self._llm = llm
        self._budget = budget
        self._notifier = notifier
        self._output_dir = Path(output_dir)
        self._clock = clock
        self._prompts_dir = prompts_dir if prompts_dir is not None else get_settings().prompts_dir
        self._lag = timedelta(
            minutes=lag_minutes if lag_minutes is not None else get_settings().digest_lag_minutes
        )
        self._md_env, self._html_env = _environments()

    async def _window_start(
        self, conn, tenant_id: str, window_end: datetime
    ) -> tuple[datetime, datetime]:
        """Returns (display start, query start). Consecutive windows never overlap."""
        detail = await repo.last_delivery_detail(conn, SINK, tenant_id)
        prev_end: datetime | None = None
        if detail and detail.get("window_end"):
            try:
                prev_end = datetime.fromisoformat(detail["window_end"])
            except ValueError:
                prev_end = None
        if prev_end is None:  # no digest yet, or a delivery recorded without window_end
            last = await repo.last_delivery_at(conn, SINK, tenant_id)
            prev_end = last
        if prev_end is None:
            start = window_end - DEFAULT_WINDOW
            return start, start
        # query_articles bounds are inclusive: start just after the previous window_end.
        return prev_end, prev_end + timedelta(microseconds=1)

    async def build(
        self, tenant_id: str, window_end: datetime | None = None
    ) -> DigestResult | None:
        window_end = (window_end or (self._clock() - self._lag)).replace(second=0, microsecond=0)
        digest_id = f"{tenant_id}:{window_end:%Y%m%d%H%M}"

        sections: list[dict[str, Any]] = []
        async with self._engine.connect() as conn:
            window_start, query_start = await self._window_start(conn, tenant_id, window_end)
            for topic in self._config.topics_for_tenant(tenant_id):
                items = await self._topic_items(conn, topic, query_start, window_end)
                if items:
                    sections.append({"topic": topic, "items": items})

        if not sections:
            return None

        for s in sections:
            s["summary"] = await self._summary(s["topic"].description, s["items"])

        ctx = {
            "tenant": tenant_id,
            "window_start": window_start,
            "window_end": window_end,
            "sections": [
                {
                    "id": s["topic"].id,
                    "description": s["topic"].description,
                    "summary": s["summary"],
                    "items": s["items"],
                }
                for s in sections
            ],
        }
        markdown = self._md_env.get_template("digest.md.j2").render(**ctx)
        html = self._html_env.get_template("digest.html.j2").render(**ctx)

        out_dir = self._output_dir / tenant_id
        out_dir.mkdir(parents=True, exist_ok=True)
        stem = f"{window_end:%Y-%m-%d_%H%M}"
        paths = [out_dir / f"{stem}.md", out_dir / f"{stem}.html"]
        paths[0].write_text(markdown, encoding="utf-8")
        paths[1].write_text(html, encoding="utf-8")
        n_items = sum(len(s["items"]) for s in sections)
        log.info("digest_built", tenant=tenant_id, digest_id=digest_id, n_items=n_items)
        return DigestResult(digest_id, markdown, html, paths, n_items, window_end)

    async def _topic_items(self, conn, topic, since: datetime, window_end: datetime) -> list[dict]:
        views = await repo.query_articles(
            conn,
            topic_ids=[topic.id],
            since=since,
            until=window_end,
            as_of=self._clock(),  # see enrichments that landed after window_end
            canonical_only=True,
            min_relevance=(topic.id, topic.digest_min_relevance),
            limit=QUERY_LIMIT,
        )
        views.sort(key=lambda v: (v.relevance[topic.id], v.ingested_at), reverse=True)
        top = views[:TOP_N]
        cluster_ids = [v.cluster_id for v in top if v.cluster_id]
        sizes = await repo.cluster_sizes(conn, cluster_ids, as_of=self._clock())
        return [
            {
                "title": v.title,
                "url": v.url,
                "summary": v.summary,
                "source_domain": v.source_domain,
                "n_sources": sizes.get(v.cluster_id or "", 1),
                "relevance": v.relevance[topic.id],
            }
            for v in top
        ]

    async def _summary(self, description: str, items: list[dict]) -> str | None:
        if self._llm is None or not await self._budget.allows("normal"):
            return None
        # format_map substitutes values verbatim, so untrusted braces need no escaping.
        lines = [f"- {i['title']} — {(i['summary'] or '')[:SUMMARY_SNIPPET]}" for i in items]
        variables = {"topic": description, "items": "\n".join(lines)}
        return await self._llm.summarize(self._prompts_dir / PROMPT_NAME, variables)

    async def run_and_send(self, tenant_id: str) -> bool:
        digest_cfg = self._config.tenant(tenant_id).digest
        if digest_cfg is None:
            log.info("digest_not_configured", tenant=tenant_id)
            return False
        result = await self.build(tenant_id)
        if result is None:
            log.info("digest_empty", tenant=tenant_id)
            return False
        async with self._engine.connect() as conn:
            if await repo.was_delivered(conn, SINK, result.digest_id, tenant_id):
                log.info("digest_already_delivered", digest_id=result.digest_id)
                return False

        window_end = result.digest_id.rsplit(":", 1)[1]
        subject = f"News digest {tenant_id} {window_end[:4]}-{window_end[4:6]}-{window_end[6:8]}"
        for channel in digest_cfg.channels:
            html = result.html if channel.startswith("email:") else None
            await self._notifier.send(channel, subject, result.markdown, html)

        async with self._engine.begin() as conn:
            await repo.record_delivery(
                conn,
                SINK,
                result.digest_id,
                tenant_id,
                "sent",
                {"n_items": result.n_items, "window_end": result.window_end.isoformat()},
            )
        log.info("digest_sent", digest_id=result.digest_id, channels=digest_cfg.channels)
        return True
