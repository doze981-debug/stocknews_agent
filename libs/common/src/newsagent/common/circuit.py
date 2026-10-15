"""Redis-backed circuit breaker: `threshold` consecutive failures -> open for `cooldown_s`."""

import time
from collections.abc import Callable

from newsagent.common.metrics import CIRCUIT_OPEN
from redis.asyncio import Redis

# Breakers are per provider or per source: keys of a removed/renamed source must not live
# forever. Every write refreshes the TTL, so a live breaker never loses its state.
KEY_TTL_S = 7 * 86400


class CircuitBreaker:
    def __init__(
        self,
        redis: Redis,
        name: str,
        threshold: int = 5,
        cooldown_s: int = 600,
        *,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._redis = redis
        self._name = name
        self._threshold = threshold
        self._cooldown_s = cooldown_s
        self._clock = clock
        self._fails_key = f"cb:{name}:fails"
        self._open_key = f"cb:{name}:open_until"

    def _gauge(self, is_open: bool) -> None:
        CIRCUIT_OPEN.labels(provider=self._name).set(1 if is_open else 0)

    async def is_open(self) -> bool:
        raw = await self._redis.get(self._open_key)
        opened = raw is not None and self._clock() < float(raw)
        self._gauge(opened)
        return opened

    async def record_success(self) -> None:
        await self._redis.delete(self._fails_key)

    async def record_failure(self) -> None:
        fails = await self._redis.incr(self._fails_key)
        await self._redis.expire(self._fails_key, KEY_TTL_S)
        if fails >= self._threshold:
            await self._redis.set(
                self._open_key,
                str(self._clock() + self._cooldown_s),
                ex=max(KEY_TTL_S, self._cooldown_s),
            )
            await self._redis.delete(self._fails_key)
            self._gauge(True)
