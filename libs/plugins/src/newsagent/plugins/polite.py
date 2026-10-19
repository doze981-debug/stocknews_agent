"""Polite crawling: robots.txt (RFC 9309) plus a per-domain token bucket.

Decisions (the first two follow the task brief, which wins over RFC 9309 on 4xx):
  * robots.txt fetch fails (transport error, netguard refusal) or any 4xx other than 401/403
    -> allow. A netguard refusal means the page URL is almost certainly unsafe too, and the
    page fetch is blocked by the same client, so allowing here is harmless.
  * 401/403 -> disallow everything, but as a *temporary* refusal (cached marker for the robots
    TTL): access to robots.txt is blocked (WAF, bot challenge, rate-limit 403), not a rule, so
    the ingestor only degrades the source and never auto-disables it.
  * 5xx/429 -> temporary disallow per RFC 9309 ("unavailable"), remembered briefly under a
    separate key so a flapping host is not hammered.
Rules are cached as raw text in Redis (`robots:{domain}`), capped at 512 KB.
"""

import time
from collections.abc import Awaitable, Callable
from urllib.parse import urlsplit

import httpx
from newsagent.common.netguard import UnsafeURLError
from newsagent.common.ratelimit import TokenBucket
from newsagent.plugins.provider import Disallowed
from protego import Protego
from redis.asyncio import Redis

MAX_ROBOTS_BYTES = 512 * 1024
SERVER_ERROR_TTL_S = 300
# Cached marker for a 401/403 on robots.txt: refused, but treated as temporary (never disables).
_AUTH_DENIED = "#newsagent:robots-auth-denied\n"
_DEFAULT_PORTS = {"http": 80, "https": 443}


def domain_key(url: str) -> str:
    """Lowercased host, plus the port when it is not the scheme default."""
    parts = urlsplit(url)
    host = (parts.hostname or "").lower()
    if ":" in host:
        host = f"[{host}]"
    try:
        port = parts.port
    except ValueError:
        port = None
    if port is not None and port != _DEFAULT_PORTS.get(parts.scheme.lower()):
        return f"{host}:{port}"
    return host


class PoliteFetcher:
    def __init__(
        self,
        http: httpx.AsyncClient,
        redis: Redis,
        user_agent: str,
        default_rate_per_min: float = 6,
        robots_ttl_s: int = 86400,
        *,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], Awaitable[None]] | None = None,
    ) -> None:
        self._http = http
        self._redis = redis
        self._ua = user_agent
        self._rate = default_rate_per_min
        self._ttl = robots_ttl_s
        self._clock = clock
        self._sleep = sleep
        self._buckets: dict[tuple[str, float], TokenBucket] = {}

    async def _load_robots(self, url: str, domain: str) -> str | None:
        """Robots text for the domain, or None for a temporary disallow (5xx)."""
        key = f"robots:{domain}"
        cached = await self._redis.get(key)
        if cached is not None:
            return cached.decode("utf-8", "replace") if isinstance(cached, bytes) else cached
        if await self._redis.exists(f"{key}:down"):
            return None
        if await self._redis.exists(f"{key}:failed"):
            return ""  # negative cache: failed fetch -> allow
        # Scheme + hostname + non-default port only: never userinfo.
        robots_url = f"{urlsplit(url).scheme}://{domain}/robots.txt"
        try:
            resp = await self._http.get(robots_url)
        except (httpx.HTTPError, UnsafeURLError):
            await self._redis.set(f"{key}:failed", "1", ex=SERVER_ERROR_TTL_S)
            return ""  # failed fetch -> allow, remembered briefly
        status = resp.status_code
        if status in (401, 403):
            # Access to robots.txt itself is denied (WAF / bot challenge / rate-limit 403):
            # disallow everything, but as a *temporary* refusal so the source only degrades
            # and recovers, instead of being auto-disabled by the ingestor.
            text = _AUTH_DENIED
        elif status == 429 or status >= 500:
            await self._redis.set(f"{key}:down", "1", ex=SERVER_ERROR_TTL_S)
            return None
        elif status == 200:
            raw = resp.content
            if len(raw) > MAX_ROBOTS_BYTES:
                # Cut at the last newline so a rule is never split mid-line.
                raw = raw[:MAX_ROBOTS_BYTES]
                raw = raw[: raw.rfind(b"\n") + 1]
            text = raw.decode("utf-8", "replace")
        else:
            text = ""  # other 4xx (and stray 3xx): no rules
        await self._redis.set(key, text, ex=self._ttl)
        return text

    async def _verdict(self, url: str) -> bool | None:
        """True allowed, False forbidden by the rules, None temporarily unavailable (5xx/429)."""
        domain = domain_key(url)
        text = await self._load_robots(url, domain)
        if text is None or text == _AUTH_DENIED:
            return None
        if not text:
            return True
        token = self._ua.split("/")[0].split()[0] if self._ua.strip() else "*"
        return Protego.parse(text).can_fetch(url, token)

    async def allowed(self, url: str) -> bool:
        return bool(await self._verdict(url))

    def _bucket(self, domain: str, rate: float) -> TokenBucket:
        # NOTE: the Redis key is per domain only, so callers using different rates for the same
        # domain share one bucket state (tokens/last refill); each caller's rate only changes
        # how fast *its* acquire() sees the shared bucket refill.
        k = (domain, rate)
        if k not in self._buckets:
            kw: dict = {"clock": self._clock}
            if self._sleep is not None:
                kw["sleep"] = self._sleep
            self._buckets[k] = TokenBucket(self._redis, f"rl:domain:{domain}", rate, 1, **kw)
        return self._buckets[k]

    async def get(self, url: str, *, rate_per_min: float | None = None) -> httpx.Response:
        """Fetch `url` politely.

        Raises Disallowed (a ProviderError) if robots.txt disallows it, and TimeoutError if the per-domain
        rate-limit wait would exceed the bucket timeout.
        """
        verdict = await self._verdict(url)
        if verdict is None:
            raise Disallowed("robots.txt unavailable or access denied", temporary=True)
        if not verdict:
            raise Disallowed("disallowed by robots.txt")
        rate = self._rate if rate_per_min is None else rate_per_min
        await self._bucket(domain_key(url), rate).acquire()
        return await self._http.get(url)
