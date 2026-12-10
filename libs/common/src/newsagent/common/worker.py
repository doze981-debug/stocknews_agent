"""Consumer worker loop: ack on success, retry via reaper, DLQ on exhaustion or poison."""

import asyncio
import signal
import time
from collections.abc import Awaitable, Callable

import structlog
from newsagent.common.logging import bind_context, clear_context
from newsagent.common.metrics import CONSUMER_LAG, MESSAGES_PROCESSED
from newsagent.contracts.bus import EventBus, Message
from pydantic import ValidationError
from redis.exceptions import ResponseError

Handler = Callable[[dict], Awaitable[None]]

log = structlog.get_logger()

_MAX_BLOCK_MS = 1000


async def _handle(
    bus: EventBus, stream: str, group: str, handler: Handler, msg: Message, max_attempts: int
) -> None:
    if msg.malformed:
        await bus.dead_letter(stream, group, msg, "payload is not valid JSON")
        MESSAGES_PROCESSED.labels(stream, "dlq").inc()
        return
    if msg.attempts > max_attempts:
        await bus.dead_letter(stream, group, msg, f"max attempts exceeded ({max_attempts})")
        MESSAGES_PROCESSED.labels(stream, "dlq").inc()
        return
    if msg.trace_id:
        bind_context(trace_id=msg.trace_id)
    try:
        await handler(msg.payload)
    except ValidationError as exc:
        log.warning("poison_message", stream=stream, message_id=msg.id, error=str(exc))
        await bus.dead_letter(stream, group, msg, f"ValidationError: {exc}")
        MESSAGES_PROCESSED.labels(stream, "dlq").inc()
    except Exception:
        # No ack: the message stays pending and the reaper will redeliver it.
        log.exception("handler_failed", stream=stream, message_id=msg.id, attempts=msg.attempts)
        MESSAGES_PROCESSED.labels(stream, "error").inc()
    else:
        await bus.ack(stream, group, msg.id)
        MESSAGES_PROCESSED.labels(stream, "ok").inc()
    finally:
        clear_context()


async def process_once(
    bus: EventBus,
    stream: str,
    group: str,
    consumer: str,
    handler: Handler,
    *,
    max_attempts: int = 5,
    min_idle_ms: int = 300_000,
    reclaim: bool = False,
    block_ms: int = 5000,
) -> int:
    """Handle one batch: reclaimed messages if `reclaim`, else new ones. Returns count handled."""
    if reclaim:
        msgs = await bus.reclaim(stream, group, consumer, min_idle_ms)
    else:
        msgs = await bus.read(stream, group, consumer, block_ms=block_ms)
    for msg in msgs:
        await _handle(bus, stream, group, handler, msg, max_attempts)
    return len(msgs)


async def _loop_error(stop: asyncio.Event, stream: str, group: str) -> None:
    log.exception("consumer_loop_error", stream=stream, group=group)
    try:
        await asyncio.wait_for(stop.wait(), timeout=1.0)
    except TimeoutError:
        pass


async def run_consumer(
    bus: EventBus,
    stream: str,
    group: str,
    consumer: str,
    handler: Handler,
    *,
    stop: asyncio.Event,
    max_attempts: int = 5,
    reclaim_every_s: float = 60,
    min_idle_ms: int = 300_000,
) -> None:
    """Consume until `stop` is set; the in-flight batch is always completed (and acked)."""
    await bus.ensure_group(stream, group)
    last_reclaim = float("-inf")
    while not stop.is_set():
        try:
            if time.monotonic() - last_reclaim >= reclaim_every_s:
                last_reclaim = time.monotonic()
                await process_once(
                    bus,
                    stream,
                    group,
                    consumer,
                    handler,
                    max_attempts=max_attempts,
                    min_idle_ms=min_idle_ms,
                    reclaim=True,
                )
            await process_once(
                bus,
                stream,
                group,
                consumer,
                handler,
                max_attempts=max_attempts,
                block_ms=_MAX_BLOCK_MS,
            )
            CONSUMER_LAG.labels(stream, group).set(await bus.lag(stream, group))
        except ResponseError as exc:
            if "NOGROUP" not in str(exc):
                await _loop_error(stop, stream, group)
                continue
            # Stream or group was deleted (FLUSHDB, manual cleanup, failover): recreate it.
            log.warning("consumer_group_missing_recreating", stream=stream, group=group)
            try:
                await bus.ensure_group(stream, group)
            except Exception:  # noqa: BLE001 - logged and retried by _loop_error
                await _loop_error(stop, stream, group)
        except Exception:  # noqa: BLE001 - logged and retried by _loop_error
            await _loop_error(stop, stream, group)


def install_signal_handlers(stop: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            # Windows' ProactorEventLoop does not support add_signal_handler.
            signal.signal(sig, lambda _signum, _frame: loop.call_soon_threadsafe(stop.set))
