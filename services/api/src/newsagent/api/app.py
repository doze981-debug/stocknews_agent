"""FastAPI application: article queries, DLQ inspection/replay and manual job triggers."""

import json
import re
import secrets
import uuid
from collections.abc import Callable
from datetime import datetime
from typing import Any

import structlog
from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, Response
from newsagent.common.db import repository
from newsagent.common.db.repository import ArticleView
from newsagent.common.logging import bound_context
from newsagent.common.metrics import DLQ_DEPTH
from newsagent.common.settings import Settings, utcnow
from newsagent.contracts import streams
from newsagent.contracts.bus import DATA_FIELD, EventBus
from newsagent.contracts.config import TopicsConfig
from newsagent.contracts.events import FetchJob
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel
from sqlalchemy import text

log = structlog.get_logger()


_ID_RE = re.compile(r"^\d+-\d+$")
_REPLAY_STREAMS = {streams.JOBS, streams.RAW, streams.LINKS, streams.ENRICHED, streams.ALERTS}


class JobRequest(BaseModel):
    topic_id: str
    provider: str | None = None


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


def create_app(
    settings: Settings,
    engine,
    bus: EventBus,
    redis,
    config_loader: Callable[[], TopicsConfig],
) -> FastAPI:
    api_key = settings.api_key.strip()
    if settings.env == "prod" and not api_key:
        raise RuntimeError("API_KEY must be set when ENV=prod")

    auth_enabled = bool(api_key)
    if auth_enabled:  # interactive docs and the schema would otherwise be public
        app = FastAPI(title="newsagent api", docs_url=None, redoc_url=None, openapi_url=None)
    else:
        app = FastAPI(title="newsagent api")

    async def require_key(x_api_key: str | None = Header(default=None)) -> None:
        if not auth_enabled:
            return
        if x_api_key is None or not secrets.compare_digest(x_api_key.encode(), api_key.encode()):
            raise HTTPException(status_code=401, detail="invalid api key")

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
                requested_at=utcnow(),
            )
            with bound_context(trace_id=job.job_id):
                await bus.publish(streams.JOBS, job)
            job_ids.append(job.job_id)
        return {"job_ids": job_ids}

    app.include_router(api)
    return app
