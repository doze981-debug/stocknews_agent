"""Distributed token bucket backed by a Redis hash and one atomic Lua script."""

import asyncio
import time
from collections.abc import Awaitable, Callable

from redis.asyncio import Redis

# KEYS[1]=hash; ARGV: now(s), rate_per_minute, burst. Returns 0 (token taken) or ms to wait.
_LUA = """
local now = tonumber(ARGV[1])
local rate = tonumber(ARGV[2]) / 60.0
local burst = tonumber(ARGV[3])
local tokens = tonumber(redis.call('HGET', KEYS[1], 'tokens'))
local ts = tonumber(redis.call('HGET', KEYS[1], 'ts'))
if tokens == nil then tokens = burst; ts = now end
tokens = math.min(burst, tokens + math.max(0, now - ts) * rate)
local wait = 0
if tokens >= 1 then
  tokens = tokens - 1
else
  wait = math.ceil((1 - tokens) / rate * 1000)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('EXPIRE', KEYS[1], 3600)
return wait
"""


class TokenBucket:
    def __init__(
        self,
        redis: Redis,
        key: str,
        rate_per_minute: float,
        burst: int,
        *,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._redis = redis
        self._key = key
        self._rate = rate_per_minute
        self._burst = burst
        self._clock = clock
        self._sleep = sleep
        self._script = redis.register_script(_LUA)

    async def _try(self) -> int:
        return int(
            await self._script(keys=[self._key], args=[self._clock(), self._rate, self._burst])
        )

    async def acquire(self, timeout_s: float = 60) -> None:
        deadline = self._clock() + timeout_s
        while True:
            wait_ms = await self._try()
            if wait_ms <= 0:
                return
            wait_s = wait_ms / 1000
            if self._clock() + wait_s > deadline:
                raise TimeoutError(f"rate limit {self._key}: no token within {timeout_s}s")
            await self._sleep(wait_s)
