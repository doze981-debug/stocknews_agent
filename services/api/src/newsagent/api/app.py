"""FastAPI application: article queries, DLQ inspection/replay, manual job triggers and the
authenticated topic-management API `/v1` (spec 7)."""

import asyncio
import json
import logging
import re
import secrets
import uuid
from collections import Counter
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx
import structlog
from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, Response
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from newsagent.api.v1 import build_v1_router, slugify
from newsagent.common.auth import hash_key
from newsagent.common.db import repository
from newsagent.common.db import topics_repo as tr
from newsagent.common.db.repository import ArticleView
from newsagent.common.db.topics_repo import UserRow
from newsagent.common.logging import bound_context
from newsagent.common.metrics import DLQ_DEPTH
from newsagent.common.settings import Settings, utcnow
from newsagent.contracts import streams
from newsagent.contracts.bus import DATA_FIELD, EventBus
from newsagent.contracts.config import TopicsConfig
from newsagent.contracts.events import FetchJob
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field
from sqlalchemy import text

log = structlog.get_logger()

__all__ = ["RedactFeedbackTokens", "check_startup", "create_app", "slugify"]


_ID_RE = re.compile(r"^\d+-\d+$")
_REPLAY_STREAMS = {streams.JOBS, streams.RAW, streams.LINKS, streams.ENRICHED, streams.ALERTS}
_DASHBOARD_PATH = Path(__file__).parent / "static" / "dashboard" / "index.html"


class JobRequest(BaseModel):
    topic_id: str
    provider: str | None = None


class BatchTranslateRequest(BaseModel):
    texts: list[str] = Field(..., max_length=100)
    target: str = "it"
    source: str = "auto"


def _s(value: Any) -> str:
    return value.decode("utf-8", "replace") if isinstance(value, bytes) else str(value)


def _decode_dlq(entry_id: Any, fields: dict) -> dict[str, Any]:
    """DLQ entry -> response dict; tolerant of entries that are not valid DeadLetter JSON."""
    f = {_s(k): _s(v) for k, v in fields.items()}
    try:
        data = json.loads(f.get(DATA_FIELD, ""))
    except ValueError:
        data = None
    if not isinstance(data, dict):
        data = {"payload": {"raw": f.get(DATA_FIELD, "")}, "error": "malformed dlq entry"}
    return {
        "message_id": _s(entry_id),
        "stream": data.get("stream"),
        "error": data.get("error"),
        "attempts": data.get("attempts"),
        "failed_at": data.get("failed_at"),
        "payload": data.get("payload"),
        "original_message_id": data.get("message_id"),
    }


_FEEDBACK_PATH_RE = re.compile(r"(/v1/feedback/t/)[^\s?\"']+(\?[^\s\"']*)?")


def redact_feedback_tokens(text: str) -> str:
    """Signed feedback tokens are bearer credentials: never let them reach the logs."""
    return _FEEDBACK_PATH_RE.sub(r"\1[redacted]", text)


class RedactFeedbackTokens(logging.Filter):
    """Filter for the uvicorn access logger (args: client, method, path, version, status)."""

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.args, tuple):
            record.args = tuple(
                redact_feedback_tokens(a) if isinstance(a, str) else a for a in record.args
            )
        if isinstance(record.msg, str):
            record.msg = redact_feedback_tokens(record.msg)
        return True


def install_log_redaction() -> None:
    """Idempotently attach the token redaction to the uvicorn access/error loggers."""
    for name in ("uvicorn.access", "uvicorn.error"):
        logger = logging.getLogger(name)
        if not any(isinstance(f, RedactFeedbackTokens) for f in logger.filters):
            logger.addFilter(RedactFeedbackTokens())


async def check_startup(settings: Settings, engine) -> None:
    """Refuse to start in prod when misconfigured (spec 7.1, extended phase-1 rule):
    FEEDBACK_SECRET missing or shorter than 32 characters, or no user and no ADMIN_API_KEY."""
    problems = settings.validate_prod()
    if settings.env == "prod" and not settings.admin_api_key.strip():
        async with engine.connect() as conn:
            if await tr.count_users(conn) == 0:
                problems.append("ENV=prod requires at least one user or ADMIN_API_KEY")
    if problems:
        raise RuntimeError("; ".join(problems))


def create_app(
    settings: Settings,
    engine,
    bus: EventBus,
    redis,
    config_loader: Callable[[], TopicsConfig],
    clock: Callable[[], datetime] = utcnow,
) -> FastAPI:
    """`config_loader` returns the live topic config (the TopicRegistry snapshot in production).

    The DB-dependent part of the prod start rules lives in `check_startup` (async).
    """
    problems = settings.validate_prod()
    if problems:
        raise RuntimeError("; ".join(problems))
    api_key = settings.api_key.strip()  # phase-1 key: alias of the admin user

    # Phase-1 behaviour kept for local development: no legacy key in dev -> admin routes open.
    open_admin_routes = settings.env == "dev" and not api_key
    install_log_redaction()
    if open_admin_routes:
        log.warning(
            "admin_routes_open",
            reason="ENV=dev and no API_KEY: /articles, /dlq and /jobs need no key",
        )
    if open_admin_routes:
        app = FastAPI(title="newsagent api")
    else:  # interactive docs and the schema would otherwise be public
        app = FastAPI(title="newsagent api", docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware("http")
    async def add_no_cache_for_dashboard(request, call_next):
        response = await call_next(request)
        if request.url.path.startswith("/dashboard"):
            response.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
            response.headers["Pragma"] = "no-cache"
            response.headers["Expires"] = "0"
        return response

    app.mount("/dashboard", StaticFiles(directory=_DASHBOARD_PATH.parent), name="dashboard")

    @app.get("/", include_in_schema=False)
    async def dashboard() -> FileResponse:
        """Serve the read-only operations console; article access remains API-key protected."""
        return FileResponse(
            _DASHBOARD_PATH,
            headers={"Cache-Control": "no-store", "X-Robots-Tag": "noindex, nofollow"},
        )

    _translation_cache: dict[tuple[str, str], str] = {}

    async def _do_translate(
        text_val: str, target: str, source: str, client: httpx.AsyncClient
    ) -> str:
        key = (text_val.strip(), target)
        if not key[0]:
            return ""
        if key in _translation_cache:
            return _translation_cache[key]
        try:
            res = await client.get(
                "https://translate.googleapis.com/translate_a/single",
                params={"client": "gtx", "sl": source, "tl": target, "dt": "t", "q": key[0]},
            )
            if res.status_code == 200:
                data = res.json()
                if data and isinstance(data, list) and data[0]:
                    tr_text = "".join(seg[0] for seg in data[0] if seg and seg[0])
                    if len(_translation_cache) > 2000:
                        _translation_cache.clear()
                    _translation_cache[key] = tr_text
                    return tr_text
        except Exception:  # noqa: BLE001
            log.warning("translation_failed", text_len=len(text_val), target=target)
        return text_val

    @app.get("/translate")
    async def translate_text(
        q: str = Query(..., min_length=1, max_length=3000),
        target: str = Query(default="it", pattern=r"^[a-z]{2}(-[A-Za-z]{2})?$"),
        source: str = Query(default="auto"),
    ) -> dict[str, str]:
        async with httpx.AsyncClient(timeout=6.0) as client:
            res = await _do_translate(q, target, source, client)
            return {"original": q, "translated": res, "target": target}

    @app.post("/translate/batch")
    async def translate_batch(req: BatchTranslateRequest) -> dict[str, Any]:
        async with httpx.AsyncClient(timeout=8.0) as client:
            tasks = [_do_translate(t, req.target, req.source, client) for t in req.texts]
            translated = await asyncio.gather(*tasks)
            return {"translated": list(translated), "target": req.target}

    @app.get("/synthesis")
    async def get_sources_synthesis(
        topic_id: str | None = None,
        target: str = Query(default="it", pattern=r"^[a-z]{2}(-[A-Za-z]{2})?$"),
        limit: int = Query(default=60, ge=5, le=200),
    ) -> dict[str, Any]:
        async with engine.connect() as conn:
            articles = await repository.query_articles(
                conn,
                topic_ids=[topic_id] if topic_id else None,
                canonical_only=False,
                limit=limit,
            )
        if not articles:
            return {
                "total_articles": 0,
                "sources": [],
                "narrative": "Nessuna notizia disponibile per elaborare la sintesi delle fonti.",
                "highlights": [],
            }

        domain_counts = Counter(a.source_domain for a in articles)
        total = len(articles)

        def friendly_name(dom: str) -> str:
            d = dom.lower()
            if "ansa" in d:
                return "ANSA"
            if "ilsole24ore" in d:
                return "Il Sole 24 Ore"
            if "finanzaonline" in d:
                return "Finanza Online"
            if "federalreserve" in d:
                return "Federal Reserve"
            if "ecb" in d:
                return "BCE"
            if "bankofengland" in d:
                return "Bank of England"
            if "google" in d:
                return "Google News"
            if "techcrunch" in d:
                return "TechCrunch"
            if "hdblog" in d:
                return "HDblog"
            if "coindesk" in d:
                return "CoinDesk"
            return dom.replace("www.", "")

        sources_summary = [
            {
                "domain": dom,
                "name": friendly_name(dom),
                "count": count,
                "percent": round((count / total) * 100, 1),
            }
            for dom, count in domain_counts.most_common()
        ]

        sorted_articles = sorted(
            articles,
            key=lambda x: (
                bool(x.is_canonical),
                max((x.relevance or {}).values()) if x.relevance else 0.5,
                x.published_at or x.ingested_at,
            ),
            reverse=True,
        )

        top_items = sorted_articles[:6]
        raw_highlights = [a.title for a in top_items if a.title]

        async with httpx.AsyncClient(timeout=8.0) as client:
            tr_highlights = [
                await _do_translate(h, target, "auto", client) for h in raw_highlights
            ]

        source_names = [s["name"] for s in sources_summary[:4]]
        if len(sources_summary) > 4:
            sources_str = ", ".join(source_names) + f" e altri {len(sources_summary) - 4} canali"
        else:
            sources_str = ", ".join(source_names)

        if target == "it":
            narrative = (
                f"Rassegna aggregata su {total} notizie monitorate attraverso {len(sources_summary)} fonti "
                f"({sources_str}). I contributi principali evidenziano aggiornamenti in tempo reale "
                f"con un focus editoriale primario sulle ultime dichiarazioni e sviluppi di mercato."
            )
        else:
            narrative = (
                f"Aggregated synthesis across {total} articles from {len(sources_summary)} sources "
                f"({sources_str}). Key reporting focuses on recent market developments and verified releases."
            )

        return {
            "total_articles": total,
            "sources": sources_summary,
            "narrative": narrative,
            "highlights": tr_highlights,
        }

    def _is_legacy(key: str) -> bool:
        return bool(api_key) and secrets.compare_digest(key.encode(), api_key.encode())

    async def _user_for(key: str) -> UserRow | None:
        async with engine.connect() as conn:
            if _is_legacy(key):
                return await tr.get_admin_user(conn)
            return await tr.get_user_by_key_hash(conn, hash_key(key))

    async def current_user(x_api_key: str | None = Header(default=None)) -> UserRow:
        """User owning the `X-API-Key` (sha256 lookup of a non-revoked key); 401 otherwise."""
        user = await _user_for(x_api_key) if x_api_key else None
        # The development compose file only publishes the API on 127.0.0.1. This opt-in mode
        # avoids putting a secret in browser code for the single local operator.
        if user is None and settings.env == "dev" and settings.local_dashboard_access:
            async with engine.connect() as conn:
                user = await tr.get_admin_user(conn)
        if user is None:
            raise HTTPException(status_code=401, detail="invalid api key")
        return user

    async def require_key(x_api_key: str | None = Header(default=None)) -> None:
        """Phase-1 routes: the legacy key or an admin user's key (403 for other users)."""
        if open_admin_routes:
            return
        if x_api_key is None:
            raise HTTPException(status_code=401, detail="invalid api key")
        if _is_legacy(x_api_key):
            return
        async with engine.connect() as conn:
            user = await tr.get_user_by_key_hash(conn, hash_key(x_api_key))
        if user is None:
            raise HTTPException(status_code=401, detail="invalid api key")
        if user.role != "admin":
            raise HTTPException(status_code=403, detail="admin only")

    def load_config() -> TopicsConfig:
        try:
            return config_loader()
        except Exception as exc:
            log.exception("config_load_failed")
            raise HTTPException(status_code=503, detail="configuration unavailable") from exc

    # ---- public routes ----
    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/ready")
    async def ready(response: Response) -> dict[str, bool]:
        checks = {"redis": False, "postgres": False}
        try:
            await redis.ping()
            checks["redis"] = True
        except Exception:  # noqa: BLE001
            log.warning("ready_redis_failed")
        try:
            async with engine.connect() as c:
                await c.execute(text("SELECT 1"))
            checks["postgres"] = True
        except Exception:  # noqa: BLE001
            log.warning("ready_postgres_failed")
        if not all(checks.values()):
            response.status_code = 503
        return checks

    @app.get("/metrics")
    async def metrics() -> Response:
        try:
            DLQ_DEPTH.set(await redis.xlen(streams.DLQ))
        except Exception:  # noqa: BLE001 - serve stale metrics rather than fail the scrape
            log.warning("metrics_dlq_depth_failed")
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    # ---- protected routes ----
    api = APIRouter(dependencies=[Depends(require_key)])

    @api.get("/articles", response_model=list[ArticleView])
    async def get_articles(
        topic_id: str | None = None,
        tenant: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        as_of: datetime | None = None,
        enrichment_version: str | None = None,
        canonical_only: bool = False,
        limit: int = Query(100, ge=1, le=500),
    ) -> list[ArticleView]:
        topic_ids: list[str] | None = None
        if tenant is not None:
            config = load_config()
            try:
                config.tenant(tenant)
            except KeyError:
                raise HTTPException(status_code=404, detail="unknown tenant") from None
            topic_ids = [t.id for t in config.topics_for_tenant(tenant)]
        if topic_id is not None:
            topic_ids = [topic_id] if topic_ids is None else [t for t in topic_ids if t == topic_id]
        for value in (since, until, as_of):
            if value is not None and value.tzinfo is None:
                raise HTTPException(status_code=422, detail="datetime must be timezone-aware (UTC)")
        async with engine.connect() as conn:
            return await repository.query_articles(
                conn,
                topic_ids=topic_ids,
                since=since,
                until=until,
                as_of=as_of,
                enrichment_version=enrichment_version,
                canonical_only=canonical_only,
                limit=limit,
            )

    @api.get("/dlq")
    async def list_dlq(limit: int = Query(50, ge=1, le=500)) -> list[dict[str, Any]]:
        entries = await redis.xrevrange(streams.DLQ, count=limit)
        return [_decode_dlq(i, f) for i, f in entries]

    @api.post("/dlq/{message_id}/replay", status_code=202)
    async def replay(message_id: str) -> dict[str, str]:
        if not _ID_RE.match(message_id):
            raise HTTPException(status_code=404, detail="dlq entry not found")
        entries = await redis.xrange(streams.DLQ, min=message_id, max=message_id, count=1)
        if not entries or _s(entries[0][0]) != message_id:
            raise HTTPException(status_code=404, detail="dlq entry not found")
        entry_id, fields = entries[0]
        item = _decode_dlq(entry_id, fields)
        payload, stream = item["payload"], item["stream"]
        if (
            stream not in _REPLAY_STREAMS
            or not isinstance(payload, dict)
            or set(payload) == {"raw"}
        ):
            raise HTTPException(status_code=409, detail="entry cannot be replayed")
        # Claim the entry first: only the caller whose XDEL succeeds may publish.
        if not await redis.xdel(streams.DLQ, message_id):
            raise HTTPException(status_code=404, detail="dlq entry not found")
        try:
            # Republish the original payload verbatim (no model revalidation).
            await redis.xadd(
                stream,
                {DATA_FIELD: json.dumps(payload)},
                maxlen=streams.maxlen_for(stream),
                approximate=True,
            )
        except Exception as exc:
            log.exception("dlq_replay_publish_failed", message_id=message_id)
            try:  # best effort: put the entry back so it is not lost
                await redis.xadd(
                    streams.DLQ, fields, maxlen=streams.maxlen_for(streams.DLQ), approximate=True
                )
            except Exception:
                log.exception("dlq_replay_restore_failed", message_id=message_id)
            raise HTTPException(status_code=503, detail="replay failed") from exc
        log.info("dlq_replayed", message_id=message_id, stream=stream)
        return {"replayed": message_id, "stream": stream}

    @api.post("/jobs", status_code=202)
    async def trigger_jobs(req: JobRequest) -> dict[str, list[str]]:
        config = load_config()
        try:
            topic = config.topic(req.topic_id)
        except KeyError:
            raise HTTPException(status_code=404, detail="unknown topic") from None
        if req.provider is None:
            providers = list(topic.providers)
        elif req.provider in topic.providers:
            providers = [req.provider]
        else:
            raise HTTPException(status_code=404, detail="provider not configured for topic")
        job_ids: list[str] = []
        for provider in providers:
            job = FetchJob(
                job_id=uuid.uuid4().hex,
                topic_id=topic.id,
                provider=provider,
                params=dict(topic.providers[provider]),
                requested_at=clock(),
            )
            with bound_context(trace_id=job.job_id):
                await bus.publish(streams.JOBS, job)
            job_ids.append(job.job_id)
        return {"job_ids": job_ids}

    app.include_router(api)
    app.include_router(build_v1_router(settings, engine, bus, redis, current_user, clock))
    return app
