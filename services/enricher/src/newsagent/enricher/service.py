"""Enricher: full-text, language, clustering, LLM enrichment, alerts and re-enrich queue."""

import json
from collections.abc import Callable
from datetime import datetime

import httpx
import structlog
from newsagent.common.budget import LlmBudget
from newsagent.common.logging import bind_context
from newsagent.common.metrics import ENRICH_LATENCY_S
from newsagent.common.settings import utcnow
from newsagent.contracts.bus import EventBus
from newsagent.contracts.config import TopicConfig, TopicsConfig
from newsagent.contracts.events import AlertCandidate, EnrichedArticle, Entity, RawArticle
from newsagent.contracts.streams import ALERTS, ENRICHED
from newsagent.enricher.cluster import ClusterIndex
from newsagent.enricher.fulltext import detect_lang, fetch_fulltext
from newsagent.enricher.llm import LlmEnricher, LlmResult, charging
from newsagent.enricher.prefilter import candidate_topics, keyword_scores
from redis.asyncio import Redis

REENRICH_QUEUE = "reenrich:queue"
REENRICH_MAX = 10_000
MAX_TEXT_CHARS = 4000
MAX_BODY_CHARS = 20_000  # cap of body_text placed on the bus (Redis memory)

log = structlog.get_logger(__name__)


def _decode_queued(item: str) -> tuple[RawArticle, str | None]:
    """Parse a re-enrich queue item: {"raw": ..., "lang": ...} (legacy: the bare RawArticle)."""
    data = json.loads(item)
    if isinstance(data, dict) and "raw" in data:
        return RawArticle.model_validate(data["raw"]), data.get("lang")
    return RawArticle.model_validate(data), None


def _text(title: str, summary: str | None, body: str | None) -> str:
    return f"{title}\n{summary or ''}\n{body or ''}"[:MAX_TEXT_CHARS]


def _none(_key: str) -> None:
    return None


class EnricherService:
    def __init__(
        self,
        bus: EventBus,
        redis: Redis,
        config_provider: Callable[[], TopicsConfig],
        http: httpx.AsyncClient,
        cluster: ClusterIndex,
        llm: LlmEnricher,
        budget: LlmBudget,
        clock: Callable[[], datetime] = utcnow,
        *,
        owner_of: Callable[[str], str | None] = _none,
        user_budget_usd: Callable[[str], float | None] = _none,
    ) -> None:
        self._bus = bus
        self._redis = redis
        self._config = config_provider  # live registry snapshot, read per article
        self._owner_of = owner_of
        self._user_budget_usd = user_budget_usd
        self._http = http
        self._cluster = cluster
        self._llm = llm
        self._budget = budget
        self._clock = clock

    def _candidates(self, raw: RawArticle, text: str) -> list[TopicConfig]:
        topics = self._config().topics
        scores = keyword_scores(text, topics)
        ids = set(candidate_topics(scores, raw.source_domain, topics))
        return [t for t in topics if t.id in ids]

    async def _publish(
        self,
        raw: RawArticle,
        cluster_id: str,
        is_canonical: bool,
        lang: str | None,
        body: str | None,
        res: LlmResult | None,
        version: str,
    ) -> None:
        enriched_at = self._clock()
        entities: list[Entity] = res.entities if res else []
        relevance = res.relevance if res else {}
        event = EnrichedArticle(
            raw=raw,
            cluster_id=cluster_id,
            is_canonical=is_canonical,
            lang=lang,
            body_text=body[:MAX_BODY_CHARS] if body else body,
            entities=entities,
            relevance=relevance,
            sentiment=res.sentiment if res else None,
            enrichment_version=version,
            enriched_at=enriched_at,
        )
        await self._bus.publish(ENRICHED, event)
        ENRICH_LATENCY_S.observe((enriched_at - raw.ingested_at).total_seconds())
        if not is_canonical:
            return
        for topic in self._config().topics:
            rel = relevance.get(topic.id)
            if rel is not None and rel >= topic.alert_threshold:
                await self._bus.publish(
                    ALERTS,
                    AlertCandidate(
                        article_id=raw.article_id,
                        topic_id=topic.id,
                        tenant=topic.tenant,
                        title=raw.title,
                        url=str(raw.url),
                        relevance=rel,
                        cluster_id=cluster_id,
                        enriched_at=enriched_at,
                    ),
                )

    async def _enrich(
        self, raw: RawArticle, text: str, cands: list[TopicConfig]
    ) -> tuple[LlmResult | None, bool]:
        """Returns (result, attempted). attempted is False when a budget forbids the call.

        Both the global budget and the per-user one (spec 6.5) must allow the call; the user is
        the owner of the highest-priority candidate topic, who is also charged for it.
        """
        priority = "high" if any(t.priority == "high" for t in cands) else "normal"
        if not await self._budget.allows(priority):
            log.info("llm_skipped_budget", article_id=raw.article_id)
            return None, False
        user_budget = self._user_budget(cands)
        if user_budget is not None and not await user_budget.allows(priority):
            log.info("llm_skipped_user_budget", article_id=raw.article_id, user=user_budget.scope)
            return None, False
        extra = (user_budget,) if user_budget is not None else ()
        with charging(*extra):
            return await self._llm.enrich(raw.title, text, cands), True

    def _user_budget(self, cands: list[TopicConfig]) -> LlmBudget | None:
        lead = next((t for t in cands if t.priority == "high"), cands[0])
        owner = self._owner_of(lead.id)
        if owner is None:
            return None
        daily = self._user_budget_usd(owner)
        if daily is None:
            return None
        try:
            return LlmBudget(self._redis, daily, self._clock, scope=owner)
        except ValueError:
            log.warning("invalid_budget_scope", owner=owner)
            return None

    def _version(self, res: LlmResult | None) -> str:
        return f"llm={res.model};prompt={self._llm.prompt_id}" if res else "none"

    async def handle_raw(self, payload: dict) -> None:
        raw = RawArticle.model_validate(payload)  # only true poison may raise ValidationError
        bind_context(article_id=raw.article_id)
        body = await fetch_fulltext(self._http, str(raw.url))
        lang = detect_lang(body or f"{raw.title}. {raw.summary or ''}")
        cluster_id, is_canonical = await self._cluster.assign(raw.article_id, raw.title)
        text = _text(raw.title, raw.summary, body)
        cands = self._candidates(raw, text)
        res: LlmResult | None = None
        if cands:
            res, attempted = await self._enrich(raw, text, cands)
            if res is None and attempted:
                item = json.dumps({"raw": raw.model_dump(mode="json"), "lang": lang})
                await self._redis.lpush(REENRICH_QUEUE, item)
                await self._redis.ltrim(REENRICH_QUEUE, 0, REENRICH_MAX - 1)
        await self._publish(raw, cluster_id, is_canonical, lang, body, res, self._version(res))

    async def process_reenrich(self, max_items: int = 50) -> int:
        done = 0
        for _ in range(max_items):
            item = await self._redis.rpop(REENRICH_QUEUE)
            if item is None:
                break
            try:
                raw, lang = _decode_queued(item)
            except ValueError:
                log.warning("reenrich_corrupt_item_dropped")
                continue
            text = _text(raw.title, raw.summary, None)
            cands = self._candidates(raw, text)
            res: LlmResult | None = None
            if cands:
                res, _ = await self._enrich(raw, text, cands)
                if res is None:
                    await self._redis.rpush(REENRICH_QUEUE, item)
                    break
            cluster_id, canonical = raw.article_id, False
            cid, flag = await self._redis.hmget(f"sh:{raw.article_id}", "cluster_id", "canonical")
            if cid is not None:
                cluster_id, canonical = cid, flag == "1"
            await self._publish(raw, cluster_id, canonical, lang, None, res, self._version(res))
            done += 1
        return done
