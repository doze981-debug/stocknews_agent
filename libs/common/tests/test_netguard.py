import ipaddress
import socket

import httpcore
import httpx
import pytest
from newsagent.common import netguard
from newsagent.common.netguard import (
    GuardedBackend,
    GuardedTransport,
    ResponseTooLarge,
    UnsafeURLError,
    effective_allow_hosts,
    is_public_ip,
    make_http_client,
    resolve_public,
)
from newsagent.common.settings import Settings
from prometheus_client import REGISTRY


def _settings(**kw) -> Settings:
    return Settings(_env_file=None, **kw)


def _blocked(reason: str) -> float:
    value = REGISTRY.get_sample_value("netguard_blocked_total", {"reason": reason})
    return value or 0.0


# --- IP classification -------------------------------------------------------


@pytest.mark.parametrize(
    "ip",
    [
        "127.0.0.1",
        "10.1.2.3",
        "172.16.0.1",
        "192.168.1.1",
        "169.254.169.254",
        "100.64.0.1",
        "0.0.0.0",
        "224.0.0.1",
        "240.0.0.1",
        "255.255.255.255",
        "::",
        "::1",
        "fc00::1",
        "fd12:3456::1",
        "fe80::1",
        "ff02::1",
        "::ffff:127.0.0.1",
        "::ffff:10.0.0.1",
        "::ffff:169.254.169.254",
        "64:ff9b::7f00:1",  # NAT64 of 127.0.0.1
        "2002:7f00:1::1",  # 6to4 of 127.0.0.1
        "::127.0.0.1",  # IPv4-compatible (deprecated)
        "::8.8.8.8",  # IPv4-compatible, even if the embedded address is public
        "2001:0:4136:e378:8000:63bf:3fff:fdd2",  # Teredo
        "64:ff9b:1::1",  # local-use NAT64
        "3fff::1",  # documentation (RFC 9637)
        "2001:db8::1",  # documentation
    ],
)
def test_private_rejected(ip):
    assert is_public_ip(ipaddress.ip_address(ip)) is False


@pytest.mark.parametrize("ip", ["8.8.8.8", "1.1.1.1", "2001:4860:4860::8888", "::ffff:8.8.8.8"])
def test_public_ok(ip):
    assert is_public_ip(ipaddress.ip_address(ip)) is True


# --- DNS resolution ------------------------------------------------------------


def _fake_getaddrinfo(addrs):
    async def fake(self, host, port, *args, **kwargs):
        out = []
        for a in addrs:
            fam = socket.AF_INET6 if ":" in a else socket.AF_INET
            sockaddr = (a, port, 0, 0) if fam == socket.AF_INET6 else (a, port)
            out.append((fam, socket.SOCK_STREAM, 6, "", sockaddr))
        return out

    return fake


async def test_resolve_any_private_rejects(monkeypatch):
    import asyncio

    loop_cls = type(asyncio.get_running_loop())
    monkeypatch.setattr(loop_cls, "getaddrinfo", _fake_getaddrinfo(["8.8.8.8", "10.0.0.1"]))
    before = _blocked("private_ip")
    with pytest.raises(UnsafeURLError) as ei:
        await resolve_public("evil.example", 443, set())
    assert ei.value.reason == "private_ip"
    assert _blocked("private_ip") == before + 1


async def test_resolve_public_ok_dedup(monkeypatch):
    import asyncio

    loop_cls = type(asyncio.get_running_loop())
    monkeypatch.setattr(
        loop_cls, "getaddrinfo", _fake_getaddrinfo(["8.8.8.8", "8.8.8.8", "2001:4860::1"])
    )
    assert await resolve_public("good.example", 443, set()) == ["8.8.8.8", "2001:4860::1"]


async def test_resolve_allowlisted_host_skips_ip_check(monkeypatch):
    import asyncio

    loop_cls = type(asyncio.get_running_loop())
    monkeypatch.setattr(loop_cls, "getaddrinfo", _fake_getaddrinfo(["127.0.0.1"]))
    assert await resolve_public("mailpit", 8025, {"mailpit"}) == ["127.0.0.1"]


async def test_resolve_literal_private_ip_rejected_without_dns():
    with pytest.raises(UnsafeURLError):
        await resolve_public("169.254.169.254", 80, set())


async def test_resolve_dns_error(monkeypatch):
    import asyncio

    async def boom(self, *a, **k):
        raise socket.gaierror("nope")

    monkeypatch.setattr(type(asyncio.get_running_loop()), "getaddrinfo", boom)
    before = _blocked("dns_error")
    with pytest.raises(UnsafeURLError) as ei:
        await resolve_public("nx.example", 443, set())
    assert ei.value.reason == "dns_error"
    assert _blocked("dns_error") == before + 1


# --- backend dials the validated IP -------------------------------------------


class _RecordingBackend(httpcore.AsyncNetworkBackend):
    def __init__(self, fail_first: bool = False):
        self.calls: list[tuple[str, int]] = []
        self.fail_first = fail_first

    async def connect_tcp(self, host, port, timeout=None, local_address=None, socket_options=None):
        self.calls.append((host, port))
        if self.fail_first and len(self.calls) == 1:
            raise httpcore.ConnectError("refused")
        return "stream"

    async def sleep(self, seconds):  # pragma: no cover
        pass


async def test_backend_dials_validated_ip_in_order(monkeypatch):
    async def fake_resolve(host, port, allow, internal=frozenset()):
        assert host == "news.example"
        return ["93.184.216.34", "93.184.216.35"]

    monkeypatch.setattr(netguard, "resolve_public", fake_resolve)
    inner = _RecordingBackend(fail_first=True)
    backend = GuardedBackend(set(), inner=inner)
    assert await backend.connect_tcp("news.example", 443) == "stream"
    assert inner.calls == [("93.184.216.34", 443), ("93.184.216.35", 443)]


async def test_backend_rejects_private_before_dial(monkeypatch):
    async def fake_resolve(host, port, allow, internal=frozenset()):
        raise UnsafeURLError("private", reason="private_ip")

    monkeypatch.setattr(netguard, "resolve_public", fake_resolve)
    inner = _RecordingBackend()
    with pytest.raises(UnsafeURLError):
        await GuardedBackend(set(), inner=inner).connect_tcp("evil.example", 80)
    assert inner.calls == []


async def test_backend_rejects_unix_socket():
    with pytest.raises(UnsafeURLError):
        await GuardedBackend(set()).connect_unix_socket("/var/run/docker.sock")


async def test_transport_blocks_private_host_end_to_end():
    """Real GuardedTransport: a literal private IP is refused before any socket opens."""
    transport = GuardedTransport(set())
    async with httpx.AsyncClient(transport=transport) as client:
        with pytest.raises(UnsafeURLError):
            await client.get("http://127.0.0.1/")


async def test_transport_rejects_scheme_and_port():
    transport = GuardedTransport(set())
    with pytest.raises(UnsafeURLError):
        await transport.handle_async_request(httpx.Request("GET", "http://example.com:8080/"))
    await transport.aclose()


# --- client: scheme / port / redirects / size ---------------------------------


def _mock(handler) -> httpx.MockTransport:
    return httpx.MockTransport(handler)


async def test_scheme_and_port_rejected():
    client = make_http_client(_settings(), transport=_mock(lambda r: httpx.Response(200)))
    async with client:
        b_scheme, b_port = _blocked("scheme"), _blocked("port")
        with pytest.raises(UnsafeURLError) as ei:
            await client.get("ftp://example.com/file")
        assert ei.value.reason == "scheme"
        with pytest.raises(UnsafeURLError) as ei:
            await client.get("http://example.com:8080/")
        assert ei.value.reason == "port"
        assert _blocked("scheme") == b_scheme + 1
        assert _blocked("port") == b_port + 1


async def test_plain_get_ok_and_user_agent():
    seen = {}

    def handler(request):
        seen["ua"] = request.headers["user-agent"]
        return httpx.Response(200, text="hello")

    async with make_http_client(_settings(), transport=_mock(handler)) as client:
        r = await client.get("https://example.com/")
    assert r.text == "hello"
    assert seen["ua"] == "newsagent/0.2"


async def test_redirect_followed_and_validated():
    def handler(request):
        if request.url.path == "/a":
            return httpx.Response(301, headers={"Location": "/b"})
        return httpx.Response(200, text="final")

    async with make_http_client(_settings(), transport=_mock(handler)) as client:
        r = await client.get("https://example.com/a")
    assert r.status_code == 200
    assert r.text == "final"
    assert str(r.url) == "https://example.com/b"
    assert [h.status_code for h in r.history] == [301]


async def test_redirect_not_followed_when_disabled():
    def handler(request):
        return httpx.Response(302, headers={"Location": "/b"})

    async with make_http_client(_settings(), transport=_mock(handler)) as client:
        r = await client.get("https://example.com/a", follow_redirects=False)
    assert r.status_code == 302
    assert r.next_request is not None


async def test_redirect_to_private_blocked():
    hits = []

    def handler(request):
        hits.append(str(request.url))
        return httpx.Response(302, headers={"Location": "http://127.0.0.1/admin"})

    async with make_http_client(_settings(), transport=_mock(handler)) as client:
        with pytest.raises(UnsafeURLError) as ei:
            await client.get("https://example.com/")
    assert ei.value.reason == "private_ip"
    assert hits == ["https://example.com/"]


async def test_redirect_to_bad_scheme_blocked():
    def handler(request):
        return httpx.Response(302, headers={"Location": "file:///etc/passwd"})

    async with make_http_client(_settings(), transport=_mock(handler)) as client:
        with pytest.raises(UnsafeURLError):
            await client.get("https://example.com/")


async def test_redirect_limit():
    def handler(request):
        n = int(request.url.path.strip("/") or 0)
        return httpx.Response(302, headers={"Location": f"/{n + 1}"})

    before = _blocked("redirect_limit")
    async with make_http_client(_settings(), transport=_mock(handler)) as client:
        with pytest.raises(UnsafeURLError) as ei:
            await client.get("https://example.com/0")
    assert ei.value.reason == "redirect_limit"
    assert _blocked("redirect_limit") == before + 1


async def test_five_redirects_allowed():
    def handler(request):
        n = int(request.url.path.strip("/") or 0)
        if n < 5:
            return httpx.Response(302, headers={"Location": f"/{n + 1}"})
        return httpx.Response(200, text="ok")

    async with make_http_client(_settings(), transport=_mock(handler)) as client:
        r = await client.get("https://example.com/0")
    assert r.text == "ok"
    assert len(r.history) == 5


async def test_max_bytes():
    body = b"x" * 6_000_000

    def handler(request):
        # streamed body without Content-Length: the running counter must stop it
        async def gen():
            for i in range(0, len(body), 65536):
                yield body[i : i + 65536]

        return httpx.Response(200, content=gen())

    before = _blocked("too_large")
    async with make_http_client(_settings(), transport=_mock(handler)) as client:
        with pytest.raises(ResponseTooLarge):
            await client.get("https://example.com/big")
    assert _blocked("too_large") == before + 1
    assert issubclass(ResponseTooLarge, UnsafeURLError)


async def test_max_bytes_content_length_rejected_early():
    def handler(request):
        return httpx.Response(200, content=b"x" * 2_000)

    async with make_http_client(_settings(), max_bytes=1_000, transport=_mock(handler)) as c:
        with pytest.raises(ResponseTooLarge):
            await c.get("https://example.com/")


async def test_max_bytes_applies_to_streaming():
    def handler(request):
        async def gen():
            for _ in range(4):
                yield b"x" * 500

        return httpx.Response(200, content=gen())  # no Content-Length

    client = make_http_client(_settings(), max_bytes=1_500, transport=_mock(handler))
    async with client, client.stream("GET", "https://example.com/") as r:
        with pytest.raises(ResponseTooLarge):
            await r.aread()


async def test_under_limit_ok():
    def handler(request):
        return httpx.Response(200, content=b"x" * 1_000)

    async with make_http_client(_settings(), max_bytes=1_000, transport=_mock(handler)) as c:
        r = await c.get("https://example.com/")
    assert len(r.content) == 1_000


async def test_timeout_default_from_settings():
    client = make_http_client(_settings(http_timeout_s=7), transport=_mock(lambda r: None))
    assert client.timeout.read == 7
    client2 = make_http_client(_settings(), timeout_s=3, transport=_mock(lambda r: None))
    assert client2.timeout.connect == 3
    await client.aclose()
    await client2.aclose()


async def test_default_client_uses_guarded_transport():
    async with make_http_client(_settings()) as client:
        assert isinstance(client._transport, GuardedTransport)
        assert client.follow_redirects is False
        assert client._mounts == {}


# --- allowlist ---------------------------------------------------------------


def test_allowlist_active_in_dev():
    s = _settings(env="dev", netguard_allow_hosts=["Mailpit", "localhost"])
    assert effective_allow_hosts(s) == {"mailpit", "localhost"}


def test_allowlist_ignored_in_prod():
    s = _settings(env="prod", netguard_allow_hosts=["localhost"])
    assert effective_allow_hosts(s) == set()


async def test_allowlist_permits_private_and_port_in_dev():
    def handler(request):
        return httpx.Response(200, text="local")

    s = _settings(env="dev", netguard_allow_hosts=["127.0.0.1"])
    async with make_http_client(s, transport=_mock(handler)) as client:
        r = await client.get("http://127.0.0.1:8025/api")
    assert r.text == "local"


async def test_allowlist_ignored_in_prod_client():
    s = _settings(env="prod", netguard_allow_hosts=["127.0.0.1"])
    async with make_http_client(s, transport=_mock(lambda r: httpx.Response(200))) as client:
        with pytest.raises(UnsafeURLError):
            await client.get("http://127.0.0.1/")


def test_settings_defaults():
    s = _settings()
    assert s.netguard_allow_hosts == []
    assert s.http_max_bytes == 5_000_000


async def test_decompressed_size_limited():
    import gzip

    bomb = gzip.compress(b"\0" * 3_000)  # tiny on the wire, 3 KB decoded

    def handler(request):
        return httpx.Response(200, content=bomb, headers={"Content-Encoding": "gzip"})

    async with make_http_client(_settings(), max_bytes=1_000, transport=_mock(handler)) as c:
        with pytest.raises(ResponseTooLarge):
            await c.get("https://example.com/")


async def test_total_timeout():
    import asyncio

    async def handler(request):
        async def slow():
            for _ in range(10):
                await asyncio.sleep(0.05)
                yield b"x"

        return httpx.Response(200, content=slow())

    async with make_http_client(_settings(), timeout_s=0.1, transport=_mock(handler)) as c:
        with pytest.raises(httpx.TimeoutException):
            await c.get("https://example.com/")


async def test_real_transport_dials_allowlisted_local_server():
    """End-to-end through GuardedTransport/GuardedBackend/AnyIOBackend on a local socket."""
    import asyncio

    async def serve(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        dev = _settings(env="dev", netguard_allow_hosts=["localhost"])
        async with make_http_client(dev) as client:
            r = await client.get(f"http://localhost:{port}/")
        assert r.text == "ok"

        prod = _settings(env="prod", netguard_allow_hosts=["localhost"])
        async with make_http_client(prod) as client:
            with pytest.raises(UnsafeURLError):
                await client.get("http://localhost/")  # resolves to loopback -> blocked
    finally:
        server.close()
        await server.wait_closed()


# --- fix round 1 regressions ------------------------------------------------


@pytest.mark.parametrize("host", ["2130706433", "0x7f.1", "127.1", "0177.0.0.1"])
async def test_numeric_ipv4_forms_blocked_by_resolver(host):
    # Real getaddrinfo: numeric hosts are parsed locally, no network involved.
    with pytest.raises(UnsafeURLError) as ei:
        await resolve_public(host, 80, set())
    assert ei.value.reason == "private_ip"


@pytest.mark.parametrize("host", ["2130706433", "0x7f.1", "127.1"])
async def test_numeric_ipv4_forms_blocked_without_dns(host):
    async with make_http_client(_settings(), transport=_mock(lambda r: httpx.Response(200))) as c:
        with pytest.raises(UnsafeURLError) as ei:
            await c.get(f"http://{host}/")
    assert ei.value.reason == "private_ip"


def test_url_without_host_is_invalid_url():
    before = _blocked("invalid_url")
    with pytest.raises(UnsafeURLError) as ei:
        netguard.check_url(httpx.URL("http:///path"), set())
    assert ei.value.reason == "invalid_url"
    assert _blocked("invalid_url") == before + 1


async def test_requests_force_identity_encoding():
    seen = []

    def handler(request):
        seen.append(request.headers.get("accept-encoding"))
        if request.url.path == "/a":
            return httpx.Response(302, headers={"Location": "/b"})
        return httpx.Response(200)

    async with make_http_client(_settings(), transport=_mock(handler)) as c:
        await c.get("https://example.com/a", headers={"Accept-Encoding": "gzip, br"})
    assert seen == ["identity", "identity"]


def _gzip_bomb_handler(decoded_size: int):
    import gzip

    bomb = gzip.compress(b"\0" * decoded_size)

    def handler(request):
        async def gen():  # no Content-Length, server ignores identity
            for i in range(0, len(bomb), 1024):
                yield bomb[i : i + 1024]

        return httpx.Response(200, content=gen(), headers={"Content-Encoding": "gzip"})

    return handler


async def test_streaming_gzip_bomb_rejected():
    handler = _gzip_bomb_handler(20_000_000)  # ~20 KB on the wire
    client = make_http_client(_settings(), transport=_mock(handler))
    async with client, client.stream("GET", "https://example.com/") as r:
        with pytest.raises(ResponseTooLarge):
            async for _ in r.aiter_bytes():
                pass


async def test_gzip_inflation_bounded_per_chunk():
    """The decoder must never materialise much more than the cap in one step."""
    sizes = []
    handler = _gzip_bomb_handler(50_000_000)
    client = make_http_client(_settings(), transport=_mock(handler))
    async with client, client.stream("GET", "https://example.com/") as r:
        with pytest.raises(ResponseTooLarge):
            async for chunk in r.aiter_bytes():
                sizes.append(len(chunk))
    assert sizes
    assert max(sizes) <= 256 * 1024


async def test_gzip_small_body_decoded_ok():
    import gzip

    def handler(request):
        return httpx.Response(
            200, content=gzip.compress(b"hello" * 100), headers={"Content-Encoding": "gzip"}
        )

    async with make_http_client(_settings(), transport=_mock(handler)) as c:
        r = await c.get("https://example.com/")
    assert r.content == b"hello" * 100


async def test_deflate_body_decoded_ok():
    import zlib

    def handler(request):
        return httpx.Response(
            200, content=zlib.compress(b"abc" * 100), headers={"Content-Encoding": "deflate"}
        )

    async with make_http_client(_settings(), transport=_mock(handler)) as c:
        r = await c.get("https://example.com/")
    assert r.content == b"abc" * 100


async def test_unsupported_encoding_rejected():
    def handler(request):
        return httpx.Response(200, content=b"xx", headers={"Content-Encoding": "br"})

    before = _blocked("encoding")
    async with make_http_client(_settings(), transport=_mock(handler)) as c:
        with pytest.raises(UnsafeURLError) as ei:
            await c.get("https://example.com/")
    assert ei.value.reason == "encoding"
    assert _blocked("encoding") == before + 1


async def test_total_timeout_streaming():
    import asyncio

    async def handler(request):
        async def slow():
            for _ in range(20):
                await asyncio.sleep(0.05)
                yield b"x"

        return httpx.Response(200, content=slow())

    client = make_http_client(_settings(), timeout_s=0.15, transport=_mock(handler))
    async with client, client.stream("GET", "https://example.com/") as r:
        with pytest.raises(httpx.TimeoutException):
            async for _ in r.aiter_raw():
                pass


async def test_block_messages_do_not_leak_path():
    def handler(request):
        return httpx.Response(200, content=b"x" * 2_000)

    async with make_http_client(_settings(), max_bytes=1_000, transport=_mock(handler)) as c:
        with pytest.raises(ResponseTooLarge) as ei:
            await c.get("https://api.example.com/botSECRET/sendMessage")
    assert "SECRET" not in str(ei.value)


# --- internal services (NETGUARD_INTERNAL_SERVICES) -----------------------------


def _prod(**kw) -> Settings:
    return _settings(env="prod", **kw)


async def _private_dns(monkeypatch, addr="172.18.0.5"):
    import asyncio

    monkeypatch.setattr(type(asyncio.get_running_loop()), "getaddrinfo", _fake_getaddrinfo([addr]))


async def test_internal_service_default_and_allowed_in_prod(monkeypatch):
    await _private_dns(monkeypatch)
    s = _prod()
    assert s.netguard_internal_services == ["rsshub:1200"]
    internal = netguard.effective_internal_services(s)
    assert await resolve_public("RssHub", 1200, set(), internal) == ["172.18.0.5"]
    netguard.check_url(httpx.URL("http://rsshub:1200/feed"), set(), internal)
    # through the real backend: dials the validated private IP
    inner = _RecordingBackend()
    backend = GuardedBackend(set(), inner=inner, internal=internal)
    assert await backend.connect_tcp("rsshub", 1200) == "stream"
    assert inner.calls == [("172.18.0.5", 1200)]


@pytest.mark.parametrize(
    "url",
    ["http://rsshub:22/", "http://rsshub:80/", "http://other-private:1200/", "http://rsshub:8080/"],
)
async def test_internal_service_exact_match_only(monkeypatch, url):
    await _private_dns(monkeypatch)
    internal = netguard.effective_internal_services(_prod())
    u = httpx.URL(url)
    with pytest.raises(UnsafeURLError):
        netguard.check_url(u, set(), internal)
        await resolve_public(u.host, u.port or 80, set(), internal)


async def test_internal_service_scheme_still_enforced():
    internal = netguard.effective_internal_services(_prod())
    with pytest.raises(UnsafeURLError) as ei:
        netguard.check_url(httpx.URL("ftp://rsshub:1200/"), set(), internal)
    assert ei.value.reason == "scheme"


async def test_redirects_into_internal_service_blocked():
    def handler(request):
        if request.url.host == "example.com":
            dest = {"/a": "http://rsshub:1200/feed", "/b": "http://rsshub:22/x"}[request.url.path]
            return httpx.Response(302, headers={"Location": dest})
        if request.url.path == "/loop":
            return httpx.Response(302, headers={"Location": "http://rsshub:1200/feed"})
        return httpx.Response(200, text="feed")

    async with make_http_client(_prod(), transport=_mock(handler), allow_internal=True) as c:
        for path, reason in (("/a", "internal_redirect"), ("/b", "port")):
            with pytest.raises(UnsafeURLError) as ei:
                await c.get("https://example.com" + path)
            assert ei.value.reason == reason
        # even from an internal origin
        with pytest.raises(UnsafeURLError) as ei:
            await c.get("http://rsshub:1200/loop")
        assert ei.value.reason == "internal_redirect"
        assert (await c.get("http://rsshub:1200/feed")).text == "feed"


async def test_internal_services_only_with_allow_internal():
    ok = _mock(lambda r: httpx.Response(200, text="feed"))
    async with make_http_client(_prod(), transport=ok) as plain:  # default: False
        with pytest.raises(UnsafeURLError):
            await plain.get("http://rsshub:1200/feed")
    async with make_http_client(_prod(), transport=ok, allow_internal=True) as catalog:
        assert (await catalog.get("http://rsshub:1200/feed")).text == "feed"


@pytest.mark.parametrize(
    "path",
    [
        "/rsshub/transform/html/http%3A%2F%2Fx",
        "/RSSHub/x",
        "//rsshub//x",
        "/./rsshub/x",
        "/a/../rsshub/x",
        "/%72sshub/x",
        "/%2572sshub/x",
        "/rsshub",
        "/rsshub?x=1",
        "/\\rsshub/x",
    ],
)
async def test_internal_service_rsshub_prefix_denied(path):
    async with make_http_client(
        _prod(), transport=_mock(lambda r: httpx.Response(200)), allow_internal=True
    ) as c:
        with pytest.raises(UnsafeURLError) as ei:
            await c.get("http://rsshub:1200" + path)
    assert ei.value.reason == "internal_path"


async def test_internal_service_normal_routes_allowed():
    async with make_http_client(
        _prod(), transport=_mock(lambda r: httpx.Response(200, text="ok")), allow_internal=True
    ) as c:
        for path in ("/reuters/world/us", "/rsshubx/y", "/x/rsshub"):
            assert (await c.get("http://rsshub:1200" + path)).text == "ok"


async def test_internal_service_not_applied_when_unlisted():
    s = _prod(netguard_internal_services=[])
    client = make_http_client(
        s, transport=_mock(lambda r: httpx.Response(200)), allow_internal=True
    )
    async with client:
        with pytest.raises(UnsafeURLError):
            await client.get("http://rsshub:1200/feed")


async def test_internal_service_keeps_size_cap():
    client = make_http_client(
        _prod(),
        transport=_mock(lambda r: httpx.Response(200, content=b"x" * 100)),
        max_bytes=10,
        allow_internal=True,
    )
    async with client:
        with pytest.raises(ResponseTooLarge):
            await client.get("http://rsshub:1200/feed")


async def test_internal_service_metric_counted_once_per_request():
    key = {"service": "rsshub:1200"}
    before = REGISTRY.get_sample_value("netguard_internal_service_total", key) or 0
    async with make_http_client(
        _prod(), transport=GuardedTransport(set(), internal={"rsshub:1200"}), allow_internal=True
    ) as c:
        # connection fails (no such host here) but the guard ran in client AND transport
        with pytest.raises(Exception):  # noqa: B017
            await c.get("http://rsshub:1200/feed")
    after = REGISTRY.get_sample_value("netguard_internal_service_total", key) or 0
    assert after == before + 1


@pytest.mark.parametrize(
    "bad",
    [
        "rsshub",
        "rsshub:0",
        "rsshub:70000",
        "rsshub:abc",
        "*.local:1200",
        "10.0.0.1:1200",
        "[::1]:1200",
        "127.1:80",
        ":1200",
        "a b:1200",
    ],
)
def test_internal_services_validation_rejects(bad):
    with pytest.raises(ValueError):
        _settings(netguard_internal_services=[bad])


def test_internal_services_validation_normalises(monkeypatch):
    s = _settings(netguard_internal_services=[" RssHub:1200 ", "feeds.internal:8080"])
    assert s.netguard_internal_services == ["rsshub:1200", "feeds.internal:8080"]
    monkeypatch.setenv("NETGUARD_INTERNAL_SERVICES", '["x:1"]')
    assert Settings(_env_file=None).netguard_internal_services == ["x:1"]
