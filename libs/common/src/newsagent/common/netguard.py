"""SSRF protection for every outbound HTTP request (spec §8.2).

Layers:

* ``check_url`` (client and transport): only ``http``/``https``, only ports 80/443,
  literal IP hosts must be public.
* ``GuardedBackend`` (httpcore network backend): resolves the host once, rejects it if
  **any** resolved address is not public, then dials the already-validated IP. There
  is no second resolution, so DNS rebinding cannot swap the target. TLS verification
  and SNI still use the original hostname (httpcore passes it to ``start_tls``).
* ``GuardedClient`` (returned by ``make_http_client``): follows redirects manually
  (max 5), re-validating each hop; caps the response size (``http_max_bytes``) and,
  for non-streamed requests, the total request time.

``NETGUARD_ALLOW_HOSTS`` lets named hosts bypass the IP and port checks, but only with
``ENV=dev``; in prod it is ignored with a warning.

Proxies: ``GuardedTransport`` never uses ``HTTP(S)_PROXY``/``ALL_PROXY`` (the client
is built with ``trust_env=False`` and a single transport). The production VPS has no
egress proxy; routing through one would bypass the IP checks anyway, since the proxy
and not this process would resolve the host.

When a custom ``transport`` is injected (tests use ``httpx.MockTransport``) the DNS
step is skipped, but scheme, port, literal-IP, redirect and size checks still apply.
"""

from __future__ import annotations

import asyncio
import ipaddress
import socket
import typing
from collections.abc import AsyncIterator, Iterable

import httpcore
import httpx
import structlog

# Private helpers of httpx, used to mirror AsyncHTTPTransport.handle_async_request
# exactly (exception mapping and response stream wrapping). Pinned via uv.lock.
from httpx._transports.default import AsyncResponseStream, map_httpcore_exceptions
from newsagent.common.metrics import NETGUARD_BLOCKED
from newsagent.common.settings import Settings

log = structlog.get_logger(__name__)

USER_AGENT = "newsagent/0.2"
ALLOWED_SCHEMES = frozenset({"http", "https"})
ALLOWED_PORTS = frozenset({80, 443})
MAX_REDIRECTS = 5
_DEFAULT_PORTS = {"http": 80, "https": 443}
_NAT64 = ipaddress.ip_network("64:ff9b::/96")

IPAddress = ipaddress.IPv4Address | ipaddress.IPv6Address


class UnsafeURLError(Exception):
    """An outbound request was refused by netguard."""

    def __init__(self, message: str, *, reason: str = "unsafe") -> None:
        super().__init__(message)
        self.reason = reason


class ResponseTooLarge(UnsafeURLError):
    """The response body exceeded the configured byte limit."""


def _block(reason: str, message: str, cls: type[UnsafeURLError] = UnsafeURLError):
    NETGUARD_BLOCKED.labels(reason=reason).inc()
    log.warning("netguard_blocked", reason=reason, detail=message)
    return cls(message, reason=reason)


def is_public_ip(ip: IPAddress) -> bool:
    """True only for globally routable unicast addresses.

    IPv6 addresses that embed an IPv4 address (IPv4-mapped, NAT64, 6to4) are judged by
    the embedded address.
    """
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped is not None:
            return is_public_ip(ip.ipv4_mapped)
        if ip in _NAT64:
            return is_public_ip(ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF))
        if ip.sixtofour is not None:
            return is_public_ip(ip.sixtofour)
        if ip.is_site_local:
            return False
    return bool(
        ip.is_global
        and not ip.is_private
        and not ip.is_loopback
        and not ip.is_link_local
        and not ip.is_multicast
        and not ip.is_reserved
        and not ip.is_unspecified
    )


def _parse_ip(host: str) -> IPAddress | None:
    try:
        return ipaddress.ip_address(host.strip("[]").split("%", 1)[0])
    except ValueError:
        return None


async def resolve_public(host: str, port: int, allow_hosts: set[str]) -> list[str]:
    """Resolve ``host`` and return its addresses, refusing if any one is not public.

    Hosts in ``allow_hosts`` (already filtered by ``effective_allow_hosts``) skip the
    IP check.
    """
    allowed = host.lower() in allow_hosts
    literal = _parse_ip(host)
    if literal is not None:
        if not allowed and not is_public_ip(literal):
            raise _block("private_ip", f"{host} is not a public address")
        return [str(literal)]

    loop = asyncio.get_running_loop()
    try:
        infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except (OSError, UnicodeError) as exc:
        raise _block("dns_error", f"cannot resolve {host}: {exc}") from exc

    addrs: list[str] = []
    for info in infos:
        addr = str(info[4][0])
        if addr not in addrs:
            addrs.append(addr)
    if not addrs:
        raise _block("dns_error", f"{host} resolved to no address")
    if allowed:
        return addrs
    for addr in addrs:
        ip = _parse_ip(addr)
        if ip is None or not is_public_ip(ip):
            raise _block("private_ip", f"{host} resolves to non-public address {addr}")
    return addrs


def check_url(url: httpx.URL, allow_hosts: typing.AbstractSet[str]) -> None:
    """Static checks that need no DNS: scheme, port, literal IP host."""
    scheme = url.scheme.lower()
    if scheme not in ALLOWED_SCHEMES:
        raise _block("scheme", f"scheme {scheme!r} not allowed: {url}")
    host = url.host.lower()
    if not host:
        raise _block("scheme", f"URL without host: {url}")
    allowed = host in allow_hosts
    port = url.port or _DEFAULT_PORTS[scheme]
    if port not in ALLOWED_PORTS and not allowed:
        raise _block("port", f"port {port} not allowed: {url}")
    ip = _parse_ip(host)
    if ip is not None and not allowed and not is_public_ip(ip):
        raise _block("private_ip", f"{host} is not a public address")


class GuardedBackend(httpcore.AsyncNetworkBackend):
    """Network backend that dials only validated public IPs."""

    def __init__(
        self,
        allow_hosts: typing.AbstractSet[str],
        inner: httpcore.AsyncNetworkBackend | None = None,
    ) -> None:
        self._allow = set(allow_hosts)
        self._inner = inner or httpcore.AnyIOBackend()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        try:
            async with asyncio.timeout(timeout):
                ips = await resolve_public(host, port, self._allow)
        except TimeoutError as exc:
            raise httpcore.ConnectTimeout(f"DNS resolution of {host} timed out") from exc
        last: Exception | None = None
        for ip in ips:
            try:
                return await self._inner.connect_tcp(
                    ip,
                    port,
                    timeout=timeout,
                    local_address=local_address,
                    socket_options=socket_options,
                )
            except (httpcore.ConnectError, httpcore.ConnectTimeout) as exc:
                last = exc
        assert last is not None
        raise last

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        raise _block("scheme", "unix sockets are not allowed")

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


class GuardedTransport(httpx.AsyncBaseTransport):
    """httpx transport over an httpcore pool that uses ``GuardedBackend``. No proxies."""

    def __init__(
        self,
        allow_hosts: typing.AbstractSet[str],
        *,
        network_backend: httpcore.AsyncNetworkBackend | None = None,
    ) -> None:
        self._allow = frozenset(allow_hosts)
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=httpx.create_ssl_context(),
            max_connections=100,
            max_keepalive_connections=20,
            keepalive_expiry=5.0,
            http1=True,
            http2=False,
            network_backend=network_backend or GuardedBackend(self._allow),
        )

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        check_url(request.url, self._allow)
        assert isinstance(request.stream, httpx.AsyncByteStream)
        req = httpcore.Request(
            method=request.method,
            url=httpcore.URL(
                scheme=request.url.raw_scheme,
                host=request.url.raw_host,
                port=request.url.port,
                target=request.url.raw_path,
            ),
            headers=request.headers.raw,
            content=request.stream,
            extensions=request.extensions,
        )
        with map_httpcore_exceptions():
            resp = await self._pool.handle_async_request(req)
        assert isinstance(resp.stream, typing.AsyncIterable)
        return httpx.Response(
            status_code=resp.status,
            headers=resp.headers,
            stream=AsyncResponseStream(resp.stream),
            extensions=resp.extensions,
        )

    async def aclose(self) -> None:
        await self._pool.aclose()


class _LimitedStream(httpx.AsyncByteStream):
    """Raw response stream with a running byte counter."""

    def __init__(self, inner: httpx.AsyncByteStream, max_bytes: int, url: httpx.URL) -> None:
        self._inner = inner
        self._max = max_bytes
        self._url = url

    async def __aiter__(self) -> AsyncIterator[bytes]:
        total = 0
        async for chunk in self._inner:
            total += len(chunk)
            if total > self._max:
                raise _too_large(self._url, self._max)
            yield chunk

    async def aclose(self) -> None:
        await self._inner.aclose()


def _too_large(url: httpx.URL, max_bytes: int) -> ResponseTooLarge:
    return typing.cast(
        ResponseTooLarge,
        _block("too_large", f"response from {url} exceeds {max_bytes} bytes", ResponseTooLarge),
    )


_UseClientDefault = type(httpx.USE_CLIENT_DEFAULT)


class GuardedClient(httpx.AsyncClient):
    """AsyncClient that validates every hop, follows redirects itself and caps size."""

    def __init__(
        self,
        *,
        allow_hosts: typing.AbstractSet[str],
        max_bytes: int,
        total_timeout_s: float | None,
        max_redirects: int = MAX_REDIRECTS,
        **kwargs: typing.Any,
    ) -> None:
        kwargs["follow_redirects"] = False
        kwargs["trust_env"] = False
        super().__init__(**kwargs)
        self._allow = frozenset(allow_hosts)
        self._max_bytes = max_bytes
        self._total_timeout_s = total_timeout_s
        self._guard_max_redirects = max_redirects

    async def send(
        self,
        request: httpx.Request,
        *,
        stream: bool = False,
        auth: typing.Any = httpx.USE_CLIENT_DEFAULT,
        follow_redirects: typing.Any = httpx.USE_CLIENT_DEFAULT,
    ) -> httpx.Response:
        # The client-level follow_redirects is False (httpx must never follow on its
        # own); by default *we* follow, re-validating each hop.
        follow = True if isinstance(follow_redirects, _UseClientDefault) else follow_redirects
        if stream or self._total_timeout_s is None:
            return await self._send_guarded(request, stream=stream, auth=auth, follow=follow)
        try:
            async with asyncio.timeout(self._total_timeout_s) as cm:
                return await self._send_guarded(request, stream=False, auth=auth, follow=follow)
        except TimeoutError as exc:
            if cm.expired():
                raise httpx.TimeoutException(
                    f"total timeout of {self._total_timeout_s}s exceeded", request=request
                ) from exc
            raise

    async def _send_guarded(
        self, request: httpx.Request, *, stream: bool, auth: typing.Any, follow: bool
    ) -> httpx.Response:
        history: list[httpx.Response] = []
        while True:
            check_url(request.url, self._allow)
            response = await super().send(request, stream=True, auth=auth, follow_redirects=False)
            try:
                response.history = list(history)
                next_request = response.next_request
                if follow and next_request is not None:
                    if len(history) >= self._guard_max_redirects:
                        raise _block(
                            "redirect_limit",
                            f"more than {self._guard_max_redirects} redirects from {request.url}",
                        )
                    await response.aclose()
                    history.append(response)
                    request = next_request
                    continue
                self._limit(response)
                if not stream:
                    await self._read_limited(response)
                return response
            except BaseException:
                await response.aclose()
                raise

    def _limit(self, response: httpx.Response) -> None:
        declared = response.headers.get("content-length")
        if declared is not None and declared.isdigit() and int(declared) > self._max_bytes:
            raise _too_large(response.url, self._max_bytes)
        assert isinstance(response.stream, httpx.AsyncByteStream)
        response.stream = _LimitedStream(response.stream, self._max_bytes, response.url)

    async def _read_limited(self, response: httpx.Response) -> None:
        # Count decoded bytes too, so a small compressed body cannot inflate unbounded.
        chunks: list[bytes] = []
        total = 0
        async for chunk in response.aiter_bytes():
            total += len(chunk)
            if total > self._max_bytes:
                raise _too_large(response.url, self._max_bytes)
            chunks.append(chunk)
        response._content = b"".join(chunks)


def effective_allow_hosts(settings: Settings) -> set[str]:
    """``NETGUARD_ALLOW_HOSTS`` as a lowercase set; empty (with a warning) unless dev."""
    hosts = {h.strip().lower() for h in settings.netguard_allow_hosts if h.strip()}
    if hosts and settings.env != "dev":
        log.warning("netguard_allowlist_ignored", env=settings.env, hosts=sorted(hosts))
        return set()
    return hosts


def make_http_client(
    settings: Settings,
    *,
    timeout_s: float | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    max_bytes: int | None = None,
) -> httpx.AsyncClient:
    """The only sanctioned way for services to build an outbound HTTP client."""
    allow = effective_allow_hosts(settings)
    timeout = settings.http_timeout_s if timeout_s is None else timeout_s
    return GuardedClient(
        allow_hosts=allow,
        max_bytes=settings.http_max_bytes if max_bytes is None else max_bytes,
        total_timeout_s=timeout,
        transport=transport if transport is not None else GuardedTransport(allow),
        timeout=timeout,
        headers={"User-Agent": USER_AGENT},
    )
