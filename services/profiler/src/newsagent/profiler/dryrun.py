"""Dry-run volume estimate for a candidate profile (spec 4.3 step 4).

Runs the selected search providers once and fetches the selected catalog sources (catalog
fetches are cached in Redis for the source's `min_interval_s`, so repeated profiling never
hits a source more often than the scheduler would). Counts are taken on a 24 h window and
rescaled to a day when the items returned cover a shorter span (capped feeds).
"""

import asyncio
import json
from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Any
from urllib.parse import urlsplit

import httpx
import structlog
from newsagent.common.db.topics_repo import SourceRow
from newsagent.contracts.config import TopicConfig
from newsagent.enricher.prefilter import candidate_topics, keyword_scores
from newsagent.plugins.provider import ProviderItem, SourceProvider
from redis.asyncio import Redis

WINDOW = timedelta(hours=24)
MIN_SPAN = timedelta(hours=1)
TOO_WIDE_ITEMS_DAY = 300
CACHE_PREFIX = "profiler:dryrun:"

log = structlog.get_logger(__name__)


def _domain(url: str) -> str:
    try:
        return (urlsplit(url).hostname or "").lower()
    except ValueError:
        return ""


async def _cached_fetch(
    redis: Redis,
    provider: SourceProvider,
    topic: TopicConfig,
    source: SourceRow,
    http: httpx.AsyncClient,
) -> list[ProviderItem]:
    key = f"{CACHE_PREFIX}{source.id}"
    try:
        cached = await redis.get(key)
    except Exception:  # noqa: BLE001 - the cache is an optimisation only
        cached = None
    if cached:
        return [ProviderItem.model_validate(i) for i in json.loads(cached)]
    items = await provider.fetch(topic, dict(source.config), http)
    try:
        payload = json.dumps(
            [
                i.model_dump(mode="json", include={"url", "title", "summary", "published_at"})
                for i in items
            ]
        )
        await redis.set(key, payload, ex=max(60, source.min_interval_s))
    except Exception:  # noqa: BLE001
        log.warning("dry_run_cache_write_failed", source_id=source.id)
    return items


async def run_dry_run(
    topic: TopicConfig,
    sources: list[SourceRow],
    *,
    providers: Mapping[str, SourceProvider],
    http: httpx.AsyncClient,
    redis: Redis,
    now: datetime,
    cost_per_call_usd: float,
    timeout_s: float,
) -> dict[str, Any]:
    collected: list[ProviderItem] = []
    errors: list[str] = []

    async def search(name: str, params: dict) -> None:
        provider = providers.get(name)
        if provider is None:
            errors.append(f"{name}: provider not available")
            return
        params = dict(params)
        if name == "gdelt":
            params["timespan"] = "24h"
        try:
            collected.extend(await provider.fetch(topic, params, http))
        except Exception as exc:  # noqa: BLE001 - one failing provider must not stop the rest
            errors.append(f"{name}: {exc}"[:300])

    async def catalog(source: SourceRow) -> None:
        provider = providers.get(source.provider)
        if provider is None:
            errors.append(f"{source.id}: provider {source.provider!r} not available")
            return
        try:
            collected.extend(await _cached_fetch(redis, provider, topic, source, http))
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{source.id}: {exc}"[:300])

    tasks = [search(n, p) for n, p in topic.providers.items()]
    tasks += [catalog(s) for s in sources]
    timed_out = False
    try:
        async with asyncio.timeout(timeout_s):
            await asyncio.gather(*tasks)
    except TimeoutError:
        timed_out = True
        log.warning("dry_run_timeout", topic_id=topic.id, timeout_s=timeout_s)

    since = now - WINDOW
    seen: set[str] = set()
    window: list[ProviderItem] = []
    for item in collected:
        if item.url in seen:
            continue
        seen.add(item.url)
        # Undated items count as fresh: the ingestor would ingest them now.
        if item.published_at is None or since < item.published_at <= now + timedelta(hours=1):
            window.append(item)

    n_match = 0
    for item in window:
        text = f"{item.title}\n{item.summary or ''}"
        scores = keyword_scores(text, [topic])
        if candidate_topics(scores, _domain(item.url), [topic]):
            n_match += 1

    dated = [i.published_at for i in window if i.published_at is not None]
    span = now - min(dated) if dated else WINDOW
    span = max(MIN_SPAN, min(WINDOW, span))
    factor = WINDOW / span
    est_items_day = round(len(window) * factor)
    est_llm_calls_day = round(n_match * factor)

    warnings: list[str] = []
    if timed_out:
        warnings.append("dry_run_timeout")
    elif n_match == 0:
        warnings.append("too_narrow")
    if est_items_day > TOO_WIDE_ITEMS_DAY:
        warnings.append("too_wide")
    return {
        "n_items": len(window),
        "n_prefilter_match": n_match,
        "est_items_day": est_items_day,
        "est_llm_calls_day": est_llm_calls_day,
        "est_llm_cost_day": round(est_llm_calls_day * cost_per_call_usd, 4),
        "warnings": warnings,
        "errors": errors,
    }
