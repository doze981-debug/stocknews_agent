import ipaddress
import socket

import httpcore
import httpx
import pytest
from newsagent.common import netguard
from newsagent.common.metrics import NETGUARD_BLOCKED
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


def _settings(**kw) -> Settings:
    return Settings(_env_file=None, **kw)


def _blocked(reason: str) -> float:
    return NETGUARD_BLOCKED.labels(reason=reason)._value.get()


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
    async def fake_resolve(host, port, allow):
        assert host == "news.example"
        return ["93.184.216.34", "93.184.216.35"]

    monkeypatch.setattr(netguard, "resolve_public", fake_resolve)
    inner = _RecordingBackend(fail_first=True)
    backend = GuardedBackend(set(), inner=inner)
    assert await backend.connect_tcp("news.example", 443) == "stream"
    assert inner.calls == [("93.184.216.34", 443), ("93.184.216.35", 443)]


async def test_backend_rejects_private_before_dial(monkeypatch):
    async def fake_resolve(host, port, allow):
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
