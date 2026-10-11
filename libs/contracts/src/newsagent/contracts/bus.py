"""Event bus abstraction and its Redis Streams implementation (at-least-once)."""

import json
from datetime import UTC, datetime
from typing import Any, NamedTuple, Protocol

from newsagent.contracts import streams
from newsagent.contracts.events import DeadLetter
from pydantic import BaseModel
from redis.asyncio import Redis
from redis.exceptions import ResponseError
from structlog.contextvars import get_contextvars

DATA_FIELD = "data"
TRACE_FIELD = "trace_id"


class Message(NamedTuple):
    id: str
    payload: dict
    attempts: int
    trace_id: str | None = None
    # True when the stream field was not valid JSON; payload is then {"raw": <string>}.
    malformed: bool = False


class EventBus(Protocol):
    async def publish(self, stream: str, event: BaseModel) -> str: ...

    async def ensure_group(self, stream: str, group: str) -> None: ...

    async def read(
        self, stream: str, group: str, consumer: str, count: int = 10, block_ms: int = 5000
    ) -> list[Message]: ...

    async def ack(self, stream: str, group: str, msg_id: str) -> None: ...

    async def reclaim(
        self, stream: str, group: str, consumer: str, min_idle_ms: int, count: int = 100
    ) -> list[Message]: ...

    async def dead_letter(self, stream: str, group: str, msg: Message, error: str) -> None: ...

    async def lag(self, stream: str, group: str) -> int: ...


def _text(value: Any) -> str:
    return value.decode("utf-8", "replace") if isinstance(value, bytes) else str(value)


def _decode(msg_id: Any, fields: dict, attempts: int) -> Message:
    f = {_text(k): _text(v) for k, v in fields.items()}
    raw = f.get(DATA_FIELD, "")
    trace_id = f.get(TRACE_FIELD)
    try:
        payload = json.loads(raw)
    except ValueError:
        payload = None
    if not isinstance(payload, dict):
        return Message(_text(msg_id), {"raw": raw}, attempts, trace_id, True)
    return Message(_text(msg_id), payload, attempts, trace_id)


class RedisStreamsBus:
    def __init__(self, redis: Redis):
        self._r = redis

    async def publish(self, stream: str, event: BaseModel) -> str:
        fields = {DATA_FIELD: event.model_dump_json()}
        trace_id = get_contextvars().get(TRACE_FIELD)
        if trace_id:
            fields[TRACE_FIELD] = str(trace_id)
        msg_id = await self._r.xadd(
            stream, fields, maxlen=streams.maxlen_for(stream), approximate=True
        )
        return _text(msg_id)

    async def ensure_group(self, stream: str, group: str) -> None:
        try:
            await self._r.xgroup_create(stream, group, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def read(
        self, stream: str, group: str, consumer: str, count: int = 10, block_ms: int = 5000
    ) -> list[Message]:
        res = await self._r.xreadgroup(
            group, consumer, {stream: ">"}, count=count, block=block_ms if block_ms > 0 else None
        )
        out: list[Message] = []
        for _stream, entries in res or []:
            for msg_id, fields in entries:
                out.append(_decode(msg_id, fields, attempts=1))
        return out

    async def ack(self, stream: str, group: str, msg_id: str) -> None:
        await self._r.xack(stream, group, msg_id)

    async def reclaim(
        self, stream: str, group: str, consumer: str, min_idle_ms: int, count: int = 100
    ) -> list[Message]:
        res = await self._r.xautoclaim(
            stream, group, consumer, min_idle_time=min_idle_ms, start_id="0-0", count=count
        )
        entries = res[1]
        out: list[Message] = []
        for msg_id, fields in entries:
            if not fields:  # entry deleted from the stream but still pending: drop it
                await self.ack(stream, group, _text(msg_id))
                continue
            # XAUTOCLAIM has already incremented the delivery counter.
            info = await self._r.xpending_range(stream, group, min=msg_id, max=msg_id, count=1)
            attempts = int(info[0]["times_delivered"]) if info else 1
            out.append(_decode(msg_id, fields, attempts))
        # res[2] (redis >= 7) lists deleted ids; the server already removed them from the PEL.
        return out

    async def dead_letter(self, stream: str, group: str, msg: Message, error: str) -> None:
        dl = DeadLetter(
            stream=stream,
            message_id=msg.id,
            payload=msg.payload,
            error=error,
            attempts=msg.attempts,
            failed_at=datetime.now(UTC),
        )
        await self.publish(streams.DLQ, dl)  # publish first: a crash in between only duplicates
        await self.ack(stream, group, msg.id)

    async def lag(self, stream: str, group: str) -> int:
        for g in await self._r.xinfo_groups(stream):
            name = g.get("name")
            if _text(name) == group:
                return int(g.get("lag") or 0)
        return 0
