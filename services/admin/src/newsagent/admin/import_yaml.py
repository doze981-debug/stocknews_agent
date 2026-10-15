"""`import-yaml`: load the phase-1 topics.yaml into the DB-backed topic registry.

Mapping decisions (see the Task 13 brief):

* report_every: the tenant digest cron becomes `cron:<cron>` evaluated in `digest.tz` (daily or
  not: `parse_report_every` accepts any 5-field cron). A cron whose mean period is below the
  15m floor falls back to `1d` with a warning; no digest means `1d`.
* Profile contract minimums (3 queries per language, 5 keywords) are met deterministically:
  short query lists are padded with the same language suffixes the profiler fallback uses,
  short keyword lists are completed by `validate_profile` from the query tokens. A profile that
  still cannot be repaired is skipped with an error line (exit code 1 at the end).
* Only the first YAML language is imported: the first entry of `languages`, unless it is not
  supported (it/en), in which case the first supported one. Anything dropped by the contract
  limits (queries 3-8 of 2-80 chars, keywords <= 20, entities <= 10, 15 feeds) is reported as a
  warning, and each feed that netguard would block (static check plus DNS) is warned about but
  still imported. The summary line counts warnings.
* `--tenant ID` imports one tenant only; importing several tenants into one owner without it
  warns. Channel import failures set exit code 1 but never prevent the topic events.
* Topic id: the YAML id when it is a valid slug, otherwise slugified. Idempotency: an existing
  id of the same owner is skipped; an id owned by someone else is an error for that topic.
* New topics are active at once (profile v1 activated, queries due now). A TopicEvent(created)
  is published best-effort; when Redis is unreachable the registry periodic reload picks the
  topic up instead.
"""

from __future__ import annotations

import asyncio
import hashlib
import re
import sys
import unicodedata
from datetime import datetime
from urllib.parse import urlsplit

import httpx
from newsagent.common import netguard, registry
from newsagent.common.db import topics_repo as tr
from newsagent.common.profile_validation import (
    MAX_KEYWORDS,
    content_tokens,
    normalize_domain,
    validate_profile,
)
from newsagent.common.settings import Settings, utcnow
from newsagent.contracts.bus import RedisStreamsBus
from newsagent.contracts.config import TenantConfig, TopicConfig, load_topics
from newsagent.contracts.events import TopicEvent
from newsagent.contracts.topics import (
    MAX_ENTITIES,
    MAX_QUERIES_PER_LANG,
    MIN_QUERIES_PER_LANG,
    SourceSpec,
    TopicProfile,
    fetch_every_s,
    next_report_after,
    parse_report_every,
    report_period_s,
)
from sqlalchemy.ext.asyncio import AsyncEngine

SLUG_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
SLUG_MAX = 60
DEFAULT_TZ = "Europe/Rome"
MIN_PERIOD_S = 900
FEED_MIN_INTERVAL_S = 900
MAX_SOURCE_IDS = 15
_PAD = {
    "it": ["ultime notizie", "novità", "analisi", "aggiornamenti", "mercati"],
    "en": ["latest news", "developments", "analysis", "outlook", "update"],
}


class _Warnings:
    count = 0


def _warn(msg: str) -> None:
    _Warnings.count += 1
    print(f"warning: {msg}", file=sys.stderr)


def _info(msg: str) -> None:
    print(msg, file=sys.stderr)


def slugify(text: str) -> str:
    folded = unicodedata.normalize("NFKD", text)
    ascii_text = "".join(c for c in folded if c.isascii()).lower()
    slug = re.sub(r"[^a-z0-9]+", "-", ascii_text).strip("-")[:SLUG_MAX].rstrip("-")
    return slug or "topic"


def topic_id_for(yaml_id: str) -> str:
    return yaml_id if SLUG_RE.fullmatch(yaml_id) and len(yaml_id) <= SLUG_MAX else slugify(yaml_id)


def report_schedule(tenant: TenantConfig, topic_id: str, now: datetime) -> tuple[str, str]:
    """(report_every, report_tz) derived from the tenant digest."""
    d = tenant.digest
    if d is None:
        return "1d", DEFAULT_TZ
    every = f"cron:{d.cron}"
    if report_period_s(parse_report_every(every), d.tz, now) < MIN_PERIOD_S:
        _warn(f"topic {topic_id}: digest cron {d.cron!r} fires more often than 15m, using 1d")
        return "1d", d.tz
    return every, d.tz


def feed_source_id(url: str) -> str:
    return "imp-" + hashlib.sha1(url.encode()).hexdigest()[:12]


def feed_spec(url: str) -> SourceSpec:
    host = urlsplit(url).hostname or "unknown"
    return SourceSpec(
        id=feed_source_id(url),
        name=f"Imported feed {host}",
        domain=host.removeprefix("www."),
        family="press",
        authority="press",
        access="rss",
        provider="rss",
        config={"feeds": [url]},
        min_interval_s=FEED_MIN_INTERVAL_S,
    )


def _pad_queries(queries: list[str], lang: str, description: str) -> list[str]:
    out = [q for q in dict.fromkeys(" ".join(q.split()) for q in queries) if 2 <= len(q) <= 80]
    base = out[0] if out else " ".join(description.split())[:60]
    for suffix in _PAD[lang]:
        if len(out) >= MIN_QUERIES_PER_LANG:
            break
        cand = f"{base} {suffix}"[:80]
        if cand not in out:
            out.append(cand)
    return out[:MAX_QUERIES_PER_LANG]


def map_profile(t: TopicConfig, feed_ids: list[str]) -> TopicProfile:
    """Phase-1 topic -> TopicProfile (not yet validated; may be short of the minimums)."""
    lang = next((x for x in t.languages if x in ("it", "en")), "en")
    if len(t.languages) > 1 or t.languages[:1] != [lang]:
        _warn(f"topic {t.id}: only the language {lang} is imported (from {t.languages})")
    queries = _pad_queries(t.queries, lang, t.description)
    kept_q = [q for q in dict.fromkeys(" ".join(q.split()) for q in t.queries) if 2 <= len(q) <= 80]
    if len(kept_q) < len(t.queries) or len(kept_q) > MAX_QUERIES_PER_LANG:
        _warn(f"topic {t.id}: queries dropped or truncated (had {len(t.queries)})")
    keywords = [k for k in t.keywords_must_any if len(k) >= 3]
    if len(keywords) > MAX_KEYWORDS:
        _warn(f"topic {t.id}: keywords truncated to {MAX_KEYWORDS} (had {len(keywords)})")
    if len(t.entities) > MAX_ENTITIES:
        _warn(f"topic {t.id}: entities truncated to {MAX_ENTITIES} (had {len(t.entities)})")
    if len(feed_ids) > MAX_SOURCE_IDS:
        _warn(f"topic {t.id}: feeds truncated to {MAX_SOURCE_IDS} (had {len(feed_ids)})")
    # Complete short keyword lists deterministically: description tokens, then query tokens,
    # then the (padded) queries themselves, like the profiler fallback.
    have = {k.casefold() for k in keywords}
    pools = [content_tokens(t.description), *(content_tokens(q) for q in queries), queries]
    for pool in pools:
        for cand in pool:
            if len(keywords) >= 5:
                break
            if cand.casefold() not in have and len(cand) >= 3:
                have.add(cand.casefold())
                keywords.append(cand)
    providers: list[str] = []
    prov = t.providers
    if (prov.get("rss") or {}).get("google_news"):
        providers.append("google_news")
    for name in ("gdelt", "finnhub"):
        if name in prov:
            providers.append(name)
    domains = [d for d in (normalize_domain(x) for x in t.trusted_domains) if d]
    if len(keywords) < 5:
        raise ValueError(f"topic {t.id}: fewer than 5 usable keywords")
    return TopicProfile(
        description=" ".join(t.description.split())[:300] or t.id,
        languages=[lang],  # type: ignore[list-item]
        queries={lang: queries},
        keywords_must_any=keywords[:MAX_KEYWORDS],
        entities=t.entities[:MAX_ENTITIES],
        source_ids=feed_ids[:MAX_SOURCE_IDS],
        search_providers=providers,  # type: ignore[arg-type]
        trusted_domains=domains,
    )


DNS_CHECK_TIMEOUT_S = 3.0


async def check_feed(settings: Settings, topic_id: str, url: str) -> None:
    """Warn when netguard would refuse `url` under the current settings (never raises)."""
    allow = netguard.effective_allow_hosts(settings)
    # Reports what the catalog client (the only one allowed internal services) would do.
    internal = netguard.effective_internal_services(settings)
    try:
        u = httpx.URL(url)
        netguard.check_url(u, allow, internal)
        port = u.port or netguard._DEFAULT_PORTS.get(u.scheme.lower(), 80)
        async with asyncio.timeout(DNS_CHECK_TIMEOUT_S):
            await netguard.resolve_public(u.host, port, allow, internal)
    except netguard.UnsafeURLError as exc:
        _warn(f"topic {topic_id}: feed {url} would be blocked by netguard ({exc.reason})")
    except (TimeoutError, httpx.InvalidURL, ValueError) as exc:
        _warn(f"topic {topic_id}: feed {url} cannot be checked ({type(exc).__name__})")


async def _publish(settings: Settings, events: list[TopicEvent]) -> None:
    if not events:
        return
    from redis.asyncio import Redis

    redis = Redis.from_url(settings.redis_url)
    try:
        bus = RedisStreamsBus(redis)
        for ev in events:
            await registry.publish_topic_event(bus, ev)
    except Exception as exc:  # noqa: BLE001 - best effort, the periodic reload covers it
        _warn(
            f"could not publish topic events ({type(exc).__name__}); registry reload will pick them up"
        )
    finally:
        await redis.aclose()


async def import_yaml(
    engine: AsyncEngine,
    settings: Settings,
    path: str,
    owner_email: str,
    tenant_id: str | None = None,
) -> int:
    _Warnings.count = 0
    try:
        cfg = load_topics(path)  # type: ignore[arg-type]
    except (OSError, ValueError) as exc:
        print(f"error: cannot load {path}: {exc}", file=sys.stderr)
        return 1
    async with engine.connect() as c:
        owner = await tr.get_user_by_email(c, owner_email)
    if owner is None:
        print(f"error: no such user: {owner_email}", file=sys.stderr)
        return 1

    if tenant_id is not None and not any(x.id == tenant_id for x in cfg.tenants):
        print(f"error: unknown tenant {tenant_id!r}", file=sys.stderr)
        return 1
    selected = [t for t in cfg.topics if tenant_id is None or t.tenant == tenant_id]
    tenants_in = sorted({t.tenant for t in selected})
    if tenant_id is None and len(tenants_in) > 1:
        _warn(
            f"topics of {len(tenants_in)} tenants ({', '.join(tenants_in)}) go to one owner; "
            "use --tenant to import one"
        )

    now = utcnow()
    failed = created = skipped = 0
    events: list[TopicEvent] = []
    used_tenants: set[str] = set()
    for t in selected:
        tid = topic_id_for(t.id)
        feeds = list(dict.fromkeys((t.providers.get("rss") or {}).get("feeds") or []))
        async with engine.connect() as probe:
            already = await tr.get_topic(probe, tid, owner_id=None) is not None
        if not already:  # DNS checks run before (outside) the write transaction
            for u in feeds:
                await check_feed(settings, t.id, u)
        try:
            async with engine.begin() as conn:
                existing = await tr.get_topic(conn, tid, owner_id=None)
                if existing is not None:
                    if existing.owner_id != owner.id:
                        raise ValueError(f"id {tid!r} belongs to another user")
                    _info(f"skip {tid}: already imported")
                    skipped += 1
                    used_tenants.add(t.tenant)
                    continue
                specs = [feed_spec(u) for u in feeds]
                for spec in specs:
                    await tr.upsert_source(conn, spec, created_by="user")
                catalog = {s.id for s in await tr.list_sources(conn, {"active"})}
                profile, notes = validate_profile(map_profile(t, [s.id for s in specs]), catalog)
                tenant = cfg.tenant(t.tenant)
                every, tz = report_schedule(tenant, tid, now)
                sched = parse_report_every(every)
                row = tr.TopicRow(
                    id=tid,
                    owner_id=owner.id,
                    subject=" ".join(t.description.split())[:500].ljust(5, "."),
                    status="active",
                    report_every=every,
                    report_tz=tz,
                    alerts_enabled=bool(tenant.alert_channels),
                    alert_threshold=t.alert_threshold,
                    report_min_relevance=t.digest_min_relevance,
                    fetch_every_s=fetch_every_s(sched, tz, now),
                    next_query_fetch_at=now,
                    next_report_at=next_report_after(sched, tz, now),
                    created_at=now,
                    updated_at=now,
                )
                await tr.insert_topic(conn, row)
                version = await tr.insert_profile(
                    conn, tid, profile, profile.description, None, "import", {"notes": notes}
                )
                await tr.activate_profile(conn, tid, version, profile.source_ids)
        except Exception as exc:  # noqa: BLE001 - one bad topic must not stop the others
            print(f"error: topic {t.id}: {type(exc).__name__}: {exc}", file=sys.stderr)
            failed += 1
            continue
        created += 1
        used_tenants.add(t.tenant)
        events.append(
            TopicEvent(topic_id=tid, owner_id=str(owner.id), op="created", version=1, at=now)
        )
        _info(f"imported {tid}")

    try:
        await _import_channels(engine, settings, cfg.tenants, used_tenants, owner.id)
    except Exception as exc:  # noqa: BLE001 - topics are committed: report, still publish
        print(f"error: channels: {type(exc).__name__}: {exc}", file=sys.stderr)
        failed += 1
    await _publish(settings, events)
    _info(
        f"import-yaml: {created} created, {skipped} skipped, {failed} failed, "
        f"{_Warnings.count} warnings"
    )
    return 1 if failed else 0


async def _import_channels(engine, settings, tenants, used, owner_id) -> None:
    books = {"telegram": settings.telegram_chats, "email": settings.email_recipients}
    refs: set[str] = set()
    for tn in tenants:
        if tn.id in used:
            refs.update(tn.alert_channels)
            if tn.digest:
                refs.update(tn.digest.channels)
    async with engine.begin() as conn:
        for ref in sorted(refs):
            kind, name = ref.split(":", 1)
            address = books[kind].get(name)
            if not address:
                _warn(f"channel {ref} has no entry in {kind.upper()} settings: skipped")
                continue
            await tr.add_channel(conn, owner_id, kind, address, verified=True)
