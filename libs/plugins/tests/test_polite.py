import fakeredis.aioredis
import httpx
import pytest
from newsagent.plugins.polite import PoliteFetcher, domain_key
from newsagent.plugins.provider import Disallowed

UA = "newsagent-test"


class Clock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t


@pytest.fixture
def redis():
    return fakeredis.aioredis.FakeRedis(decode_responses=True)


def make(redis, handler, clock=None, **kw):
    clock = clock or Clock()
    calls: list[str] = []

    def h(req: httpx.Request) -> httpx.Response:
        calls.append(str(req.url))
        return handler(req)

    async def sleep(s: float) -> None:
        clock.t += s

    http = httpx.AsyncClient(transport=httpx.MockTransport(h))
    return PoliteFetcher(http, redis, UA, clock=clock, sleep=sleep, **kw), calls, clock


def robots(body: str, status: int = 200):
    return lambda req: (
        httpx.Response(status, text=body)
        if req.url.path == "/robots.txt"
        else httpx.Response(200, text="page")
    )


async def test_robots_disallow(redis):
    f, _, _ = make(redis, robots("User-agent: *\nDisallow: /private/\n"))
    assert await f.allowed("https://Example.com/news/a")
    assert not await f.allowed("https://example.com/private/x")
    with pytest.raises(Disallowed, match="disallowed by robots.txt") as exc:
        await f.get("https://example.com/private/x")
    assert exc.value.temporary is False


async def test_robots_matches_user_agent(redis):
    body = f"User-agent: {UA}\nDisallow: /\n\nUser-agent: *\nAllow: /\n"
    f, _, _ = make(redis, robots(body))
    assert not await f.allowed("https://example.com/a")


async def test_robots_cache_ttl(redis):
    f, calls, _ = make(redis, robots("User-agent: *\nDisallow: /x\n"), robots_ttl_s=123)
    await f.allowed("https://example.com/a")
    await f.allowed("https://example.com/b")
    assert [c for c in calls if c.endswith("robots.txt")] == ["https://example.com/robots.txt"]
    assert 0 < await redis.ttl("robots:example.com") <= 123
    assert "Disallow: /x" in await redis.get("robots:example.com")


async def test_robots_403_disallow_all(redis):
    f, _, _ = make(redis, robots("", 403))
    assert not await f.allowed("https://example.com/a")


async def test_robots_404_and_failure_allow(redis):
    f, _, _ = make(redis, robots("", 404))
    assert await f.allowed("https://example.com/a")

    def boom(req):
        raise httpx.ConnectError("down")

    f2, _, _ = make(redis, boom)
    assert await f2.allowed("https://other.com/a")


async def test_robots_5xx_temporary_disallow_cached_briefly(redis):
    f, calls, _ = make(redis, robots("", 503))
    assert not await f.allowed("https://example.com/a")
    assert not await f.allowed("https://example.com/a")
    assert len(calls) == 1
    assert 0 < await redis.ttl("robots:example.com:down") <= 300


async def test_robots_size_cap(redis):
    f, _, _ = make(redis, robots("#" * (600 * 1024)))
    await f.allowed("https://example.com/a")
    assert len(await redis.get("robots:example.com")) <= 512 * 1024


async def test_domain_key_and_port():
    assert domain_key("https://Example.COM:443/x") == "example.com"
    assert domain_key("http://example.com:8080/x") == "example.com:8080"


async def test_domain_rate_limit(redis):
    f, _calls, clock = make(redis, robots(""), default_rate_per_min=6)
    start = clock.t
    await f.get("https://example.com/1")
    await f.get("https://example.com/2")  # 6/min, burst 1 -> waits 10s
    assert clock.t - start == pytest.approx(10, abs=0.1)
    t = clock.t
    await f.get("https://other.com/1")  # separate domain: no wait
    assert clock.t == t
    await f.get("https://example.com/3", rate_per_min=60)
    assert await redis.exists("rl:domain:example.com")


async def test_robots_truncated_at_last_newline(redis):
    body = "User-agent: *\nDisallow: /secret\n" + ("# pad\n" * 100_000)
    assert len(body) > 512 * 1024
    f, _, _ = make(redis, robots(body))
    assert not await f.allowed("https://example.com/secret")
    cached = await redis.get("robots:example.com")
    assert len(cached.encode()) <= 512 * 1024 and cached.endswith("\n")


async def test_robots_url_has_no_userinfo(redis):
    f, calls, _ = make(redis, robots(""))
    await f.allowed("https://user:pw@Example.com:8443/a")
    assert calls == ["https://example.com:8443/robots.txt"]


async def test_robots_429_temporary_disallow(redis):
    f, calls, _ = make(redis, robots("", 429))
    assert not await f.allowed("https://example.com/a")
    assert not await f.allowed("https://example.com/a")
    assert len(calls) == 1
    assert 0 < await redis.ttl("robots:example.com:down") <= 300


async def test_robots_failure_negative_cache(redis):
    n = 0

    def boom(req):
        nonlocal n
        n += 1
        raise httpx.ConnectError("down")

    f, _, _ = make(redis, boom)
    assert await f.allowed("https://dead.com/a")
    assert await f.allowed("https://dead.com/b")
    assert n == 1
    assert 0 < await redis.ttl("robots:dead.com:failed") <= 300


async def test_robots_unsafe_url_negative_cache(redis):
    from newsagent.common.netguard import UnsafeURLError

    n = 0

    def blocked(req):
        nonlocal n
        n += 1
        raise UnsafeURLError("blocked")

    f, _, _ = make(redis, blocked)
    assert await f.allowed("https://x.com/a")
    assert await f.allowed("https://x.com/a")
    assert n == 1


async def test_version_suffixed_ua_matches_product_token(redis):
    f, _, _ = make(redis, robots(f"User-agent: {UA}\nDisallow: /\n"))
    f._ua = f"{UA}/1.2 (+https://example.com/bot)"
    assert not await f.allowed("https://example.com/a")


async def test_wildcard_dollar_longest_match(redis):
    body = "User-agent: *\nDisallow: /*.pdf$\nDisallow: /a/\nAllow: /a/ok/\n"
    f, _, _ = make(redis, robots(body))
    assert not await f.allowed("https://example.com/doc.pdf")
    assert await f.allowed("https://example.com/doc.pdf?x=1")
    assert not await f.allowed("https://example.com/a/x")
    assert await f.allowed("https://example.com/a/ok/x")


async def test_robots_401_disallow_all(redis):
    f, _, _ = make(redis, robots("", 401))
    assert not await f.allowed("https://example.com/a")


@pytest.mark.parametrize("status", [401, 403])
async def test_robots_auth_denied_is_temporary_refusal(redis, status):
    # A WAF / rate-limit 403 on robots.txt must never look like a real rule refusal:
    # the ingestor disables sources only on non-temporary Disallowed.
    f, _, _ = make(redis, robots("", status))
    with pytest.raises(Disallowed) as exc:
        await f.get("https://example.com/a")
    assert exc.value.temporary is True


async def test_robots_rule_refusal_is_permanent(redis):
    f, _, _ = make(redis, robots("User-agent: *\nDisallow: /\n"))
    with pytest.raises(Disallowed) as exc:
        await f.get("https://example.com/a")
    assert exc.value.temporary is False


async def test_cache_expiry_refetches(redis):
    f, calls, _ = make(redis, robots(""), robots_ttl_s=10)
    await f.allowed("https://example.com/a")
    await redis.delete("robots:example.com")  # simulate TTL expiry
    await f.allowed("https://example.com/a")
    assert len([c for c in calls if c.endswith("robots.txt")]) == 2


@pytest.mark.parametrize("status", [503, 429])
async def test_robots_unavailable_raises_temporary_disallow(redis, status):
    f, _, _ = make(redis, robots("", status))
    with pytest.raises(Disallowed) as exc:
        await f.get("https://example.com/a")
    assert exc.value.temporary is True
