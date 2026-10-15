"""SSRF protection for every outbound HTTP request (spec §8.2).

Layers:

* ``check_url`` (client and transport): only ``http``/``https``, only ports 80/443,
  literal IP hosts must be public.
* ``GuardedBackend`` (httpcore network backend): resolves the host once, rejects it if
  **any** resolved address is not public, then dials the already-validated IP. There
  is no second resolution, so DNS rebinding cannot swap the target. TLS verification
  and SNI still use the original hostname (httpcore passes it to ``start_tls``).
* ``GuardedClient`` (returned by ``make_http_client``): follows redirects manually
  (max 5), re-validating each hop; forces ``Accept-Encoding: identity`` and inflates
  any gzip/deflate body itself in bounded steps; caps the decoded body size
  (``http_max_bytes``); enforces an absolute total deadline per request, also for
  ``client.stream()``.

``NETGUARD_ALLOW_HOSTS`` lets named hosts bypass the IP and port checks, but only with
``ENV=dev``; in prod it is ignored with a warning.

``NETGUARD_INTERNAL_SERVICES`` (exact ``host:port`` pairs, default ``rsshub:1200``) is honoured
in every environment: a request whose lowercased host and effective port match an entry exactly
may resolve to private IPs and use that port. Anything else about that host (other ports,
the same port on another host) stays blocked; size, deadline and decompression caps still
apply. The exception is deliberately narrow: only clients built with
``make_http_client(..., allow_internal=True)`` (the ingestor's catalog-source client) honour it;
it is matched on the ORIGINAL request URL only (a redirect hop into an internal service is
refused, reason ``internal_redirect``); and paths under ``/rsshub/`` (RSSHub's meta and
transform routes, which fetch arbitrary URLs) are refused (reason ``internal_path``).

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
import posixpath
import re
import socket
import typing
import urllib.parse
import zlib
from collections.abc import AsyncIterator, Iterable

import httpcore
import httpx
import structlog

# Private helpers of httpx, used to mirror AsyncHTTPTransport.handle_async_request
# exactly (exception mapping and response stream wrapping). Pinned via uv.lock.
from httpx._transports.default import AsyncResponseStream, map_httpcore_exceptions
from newsagent.common.metrics import NETGUARD_BLOCKED, NETGUARD_INTERNAL
from newsagent.common.settings import Settings

log = structlog.get_logger(__name__)

USER_AGENT = "newsagent/0.2"
ALLOWED_SCHEMES = frozenset({"http", "https"})
ALLOWED_PORTS = frozenset({80, 443})
MAX_REDIRECTS = 5
_DEFAULT_PORTS = {"http": 80, "https": 443}
_NAT64 = ipaddress.ip_network("64:ff9b::/96")
# Not covered (or not reliably) by the ipaddress flags: documentation prefix (RFC 9637)
# and the deprecated IPv4-compatible block ::/96 (which also holds :: and ::1).
_DENY_V6 = (ipaddress.ip_network("3fff::/20"), ipaddress.ip_network("::/96"))
_NUMERIC_HOST = re.compile(r"^[0-9][0-9a-fA-FxX.]*$")
_INFLATE_CHUNK = 64 * 1024
_IDENTITY = frozenset({"", "identity"})
_INFLATABLE = frozenset({"gzip", "x-gzip", "deflate"})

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


def is_internal_service(
    host: str, port: int, internal: typing.AbstractSet[str] = frozenset()
) -> bool:
    """True when ``host:port`` exactly matches a configured internal service."""
    return f"{host.lower()}:{port}" in internal


DENIED_INTERNAL_PREFIXES = ("/rsshub",)


def normalize_path(raw_path: str) -> str:
    """Lowercased path with percent-escapes decoded (repeatedly), backslashes turned into
    slashes and ``//``, ``/./`` and ``/../`` resolved, so prefix checks cannot be dodged."""
    path = raw_path.split("?", 1)[0].split("#", 1)[0]
    for _ in range(4):
        decoded = urllib.parse.unquote(path)
        if decoded == path:
            break
        path = decoded
    path = path.replace("\\", "/").lower()
    norm = posixpath.normpath("/" + path.lstrip("/"))
    return "/" + norm.lstrip("/")


def _denied_internal_path(raw_path: str) -> bool:
    norm = normalize_path(raw_path)
    return any(norm == p or norm.startswith(p + "/") for p in DENIED_INTERNAL_PREFIXES)


def is_public_ip(ip: IPAddress) -> bool:
    """True only for globally routable unicast addresses.

    IPv6 addresses that embed an IPv4 address (IPv4-mapped, NAT64, 6to4) are judged by
    the embedded address; IPv4-compatible (::/96), Teredo, documentation and
    site-local addresses are always refused.
    """
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped is not None:
            return is_public_ip(ip.ipv4_mapped)
        if ip in _NAT64:
            return is_public_ip(ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF))
        if ip.sixtofour is not None:
            return is_public_ip(ip.sixtofour)
        if ip.teredo is not None or ip.is_site_local or any(ip in n for n in _DENY_V6):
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
    """Parse an IP literal, including the legacy IPv4 forms libc accepts.

    ``2130706433``, ``0x7f.1``, ``0177.0.0.1`` and ``127.1`` all mean 127.0.0.1 to
    ``getaddrinfo``/``inet_aton``, so they must be judged as IPs, not hostnames.
    """
    text = host.strip("[]").split("%", 1)[0]
    try:
        return ipaddress.ip_address(text)
    except ValueError:
        pass
    if _NUMERIC_HOST.match(text):
        try:
            return ipaddress.IPv4Address(socket.inet_aton(text))
        except OSError:
            return None
    return None


def _host_port(url: httpx.URL) -> tuple[str, int]:
    return url.host.lower(), url.port or _DEFAULT_PORTS.get(url.scheme.lower(), 0)


def _redact(url: httpx.URL) -> str:
    """scheme://host[:port] only: paths and queries may carry secrets (bot tokens)."""
    port = f":{url.port}" if url.port else ""
    return f"{url.scheme}://{url.host}{port}"


async def resolve_public(
    host: str,
    port: int,
    allow_hosts: typing.AbstractSet[str],
    internal: typing.AbstractSet[str] = frozenset(),
) -> list[str]:
    """Resolve ``host`` and return its addresses, refusing if any one is not public.

    Hosts in ``allow_hosts`` (already filtered by ``effective_allow_hosts``) skip the
    IP check.
    """
    allowed = host.lower() in allow_hosts or is_internal_service(host, port, internal)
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


def check_url(
    url: httpx.URL,
    allow_hosts: typing.AbstractSet[str],
    internal: typing.AbstractSet[str] = frozenset(),
) -> None:
    """Static checks that need no DNS: scheme, port, literal IP host."""
    scheme = url.scheme.lower()
    if scheme not in ALLOWED_SCHEMES:
        raise _block("scheme", f"scheme {scheme!r} not allowed")
    host = url.host.lower()
    if not host:
        raise _block("invalid_url", "URL without host")
    port = url.port or _DEFAULT_PORTS[scheme]
    internal_hit = is_internal_service(host, port, internal)
    if internal_hit and _denied_internal_path(url.raw_path.decode("ascii", "replace")):
        raise _block("internal_path", f"path not allowed on internal service {_redact(url)}")
    allowed = host in allow_hosts or internal_hit
    if port not in ALLOWED_PORTS and not allowed:
        raise _block("port", f"port {port} not allowed: {_redact(url)}")
    ip = _parse_ip(host)
    if ip is not None and not allowed and not is_public_ip(ip):
        raise _block("private_ip", f"{host} is not a public address")


class GuardedBackend(httpcore.AsyncNetworkBackend):
    """Network backend that dials only validated public IPs."""

    def __init__(
        self,
        allow_hosts: typing.AbstractSet[str],
        inner: httpcore.AsyncNetworkBackend | None = None,
        internal: typing.AbstractSet[str] = frozenset(),
    ) -> None:
        self._allow = set(allow_hosts)
        self._internal = frozenset(internal)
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
                ips = await resolve_public(host, port, self._allow, self._internal)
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
        internal: typing.AbstractSet[str] = frozenset(),
    ) -> None:
        self._allow = frozenset(allow_hosts)
        self._internal = frozenset(internal)
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=httpx.create_ssl_context(),
            max_connections=100,
            max_keepalive_connections=20,
            keepalive_expiry=5.0,
            http1=True,
            http2=False,
            network_backend=network_backend or GuardedBackend(self._allow, internal=self._internal),
        )

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        check_url(request.url, self._allow, self._internal)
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


class _Inflater:
    """gzip/deflate decoder that never emits more than ``_INFLATE_CHUNK`` per step.

    httpx's own decoders inflate a whole network chunk at once (a 64 KB chunk of a
    zip bomb can become ~64 MB before any size check), so compressed bodies are
    decoded here, under the byte cap, and handed to httpx as identity.
    """

    def __init__(self, encoding: str) -> None:
        self._deflate = encoding == "deflate"
        self._first = True
        wbits = zlib.MAX_WBITS if self._deflate else 16 + zlib.MAX_WBITS
        self._obj = zlib.decompressobj(wbits)

    def feed(self, data: bytes) -> typing.Iterator[bytes]:
        if not data:
            return
        if self._first and self._deflate:
            # "deflate" is zlib-wrapped per RFC, but some servers send raw deflate.
            probe = zlib.decompressobj(zlib.MAX_WBITS)
            try:
                probe.decompress(data[:2])
            except zlib.error:
                self._obj = zlib.decompressobj(-zlib.MAX_WBITS)
        self._first = False
        try:
            while True:
                out = self._obj.decompress(data, _INFLATE_CHUNK)
                if out:
                    yield out
                data = self._obj.unconsumed_tail
                if not data and len(out) < _INFLATE_CHUNK:
                    return
        except zlib.error as exc:
            raise httpx.DecodingError(f"invalid compressed body: {exc}") from exc

    def flush(self) -> bytes:
        try:
            return self._obj.flush()
        except zlib.error as exc:
            raise httpx.DecodingError(f"invalid compressed body: {exc}") from exc


class _InflatingStream(httpx.AsyncByteStream):
    def __init__(self, inner: httpx.AsyncByteStream, encoding: str) -> None:
        self._inner = inner
        self._inflater = _Inflater(encoding)

    async def __aiter__(self) -> AsyncIterator[bytes]:
        async for chunk in self._inner:
            for out in self._inflater.feed(chunk):
                yield out
        tail = self._inflater.flush()
        if tail:
            yield tail

    async def aclose(self) -> None:
        await self._inner.aclose()


class _LimitedStream(httpx.AsyncByteStream):
    """Decoded response stream with a running byte counter and an absolute deadline."""

    def __init__(
        self,
        inner: httpx.AsyncByteStream,
        max_bytes: int,
        url: httpx.URL,
        deadline: float | None,
    ) -> None:
        self._inner = inner
        self._max = max_bytes
        self._url = url
        self._deadline = deadline

    async def __aiter__(self) -> AsyncIterator[bytes]:
        total = 0
        chunks = self._inner.__aiter__()
        while True:
            try:
                async with asyncio.timeout_at(self._deadline) as cm:
                    chunk = await anext(chunks)
            except StopAsyncIteration:
                return
            except TimeoutError as exc:
                if cm.expired():
                    raise httpx.ReadTimeout(
                        f"total timeout exceeded reading {_redact(self._url)}"
                    ) from exc
                raise
            total += len(chunk)
            if total > self._max:
                raise _too_large(self._url, self._max)
            yield chunk

    async def aclose(self) -> None:
        await self._inner.aclose()


def _too_large(url: httpx.URL, max_bytes: int) -> ResponseTooLarge:
    return typing.cast(
        ResponseTooLarge,
        _block(
            "too_large",
            f"response from {_redact(url)} exceeds {max_bytes} bytes",
            ResponseTooLarge,
        ),
    )


_UseClientDefault = type(httpx.USE_CLIENT_DEFAULT)


class GuardedClient(httpx.AsyncClient):
    """AsyncClient that validates every hop, follows redirects itself and caps size.

    Every request is sent with ``Accept-Encoding: identity`` (caller headers are
    overridden). A server that compresses anyway gets its gzip/deflate body inflated
    here under the byte cap; any other encoding is refused (reason ``encoding``).

    ``total_timeout_s`` is an absolute deadline per request covering connect, every
    redirect hop and the whole body, also for ``client.stream()``: once it passes, the
    next body read raises ``httpx.ReadTimeout``.
    """

    def __init__(
        self,
        *,
        allow_hosts: typing.AbstractSet[str],
        max_bytes: int,
        total_timeout_s: float | None,
        max_redirects: int = MAX_REDIRECTS,
        internal: typing.AbstractSet[str] = frozenset(),
        **kwargs: typing.Any,
    ) -> None:
        kwargs["follow_redirects"] = False
        kwargs["trust_env"] = False
        super().__init__(**kwargs)
        self._allow = frozenset(allow_hosts)
        self._internal = frozenset(internal)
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
        deadline = (
            None
            if self._total_timeout_s is None
            else asyncio.get_running_loop().time() + self._total_timeout_s
        )
        try:
            async with asyncio.timeout_at(deadline) as cm:
                response = await self._send_guarded(
                    request, auth=auth, follow=follow, deadline=deadline
                )
        except TimeoutError as exc:
            if cm.expired():
                raise httpx.TimeoutException(
                    f"total timeout of {self._total_timeout_s}s exceeded", request=request
                ) from exc
            raise
        if not stream:
            try:
                await response.aread()  # body goes through _LimitedStream (cap + deadline)
                # A response built from in-memory bytes (e.g. MockTransport) is already
                # decoded and never touches the stream; check the final size too.
                if len(response.content) > self._max_bytes:
                    raise _too_large(response.url, self._max_bytes)
            except BaseException:
                await response.aclose()
                raise
        return response

    async def _send_guarded(
        self, request: httpx.Request, *, auth: typing.Any, follow: bool, deadline: float | None
    ) -> httpx.Response:
        history: list[httpx.Response] = []
        while True:
            if history:  # redirect hop: internal services are matched on the original URL only
                if is_internal_service(*_host_port(request.url), self._internal):
                    raise _block(
                        "internal_redirect",
                        f"redirect into internal service {_redact(request.url)}",
                    )
                check_url(request.url, self._allow)
            else:
                check_url(request.url, self._allow, self._internal)
                hp = _host_port(request.url)
                if is_internal_service(*hp, self._internal):
                    NETGUARD_INTERNAL.labels(service=f"{hp[0]}:{hp[1]}").inc()
                    log.info("netguard_internal_service", service=f"{hp[0]}:{hp[1]}")
            request.headers["Accept-Encoding"] = "identity"
            response = await super().send(request, stream=True, auth=auth, follow_redirects=False)
            try:
                response.history = list(history)
                next_request = response.next_request
                if follow and next_request is not None:
                    if len(history) >= self._guard_max_redirects:
                        raise _block(
                            "redirect_limit",
                            f"more than {self._guard_max_redirects} redirects "
                            f"from {_redact(request.url)}",
                        )
                    await response.aclose()
                    history.append(response)
                    request = next_request
                    continue
                self._guard_body(response, deadline)
                return response
            except BaseException:
                await response.aclose()
                raise

    def _guard_body(self, response: httpx.Response, deadline: float | None) -> None:
        encoding = response.headers.get("content-encoding", "").strip().lower()
        if encoding not in _IDENTITY and encoding not in _INFLATABLE:
            raise _block(
                "encoding",
                f"unsupported content-encoding {encoding!r} from {_redact(response.url)}",
            )
        declared = response.headers.get("content-length")
        if declared is not None and declared.isdigit() and int(declared) > self._max_bytes:
            raise _too_large(response.url, self._max_bytes)
        assert isinstance(response.stream, httpx.AsyncByteStream)
        stream: httpx.AsyncByteStream = response.stream
        if encoding in _INFLATABLE:
            stream = _InflatingStream(stream, encoding)
            # httpx must not decode again; the declared length no longer applies.
            del response.headers["content-encoding"]
            response.headers.pop("content-length", None)
        response.stream = _LimitedStream(stream, self._max_bytes, response.url, deadline)


def effective_allow_hosts(settings: Settings) -> set[str]:
    """``NETGUARD_ALLOW_HOSTS`` as a lowercase set; empty (with a warning) unless dev."""
    hosts = {h.strip().lower() for h in settings.netguard_allow_hosts if h.strip()}
    if hosts and settings.env != "dev":
        log.warning("netguard_allowlist_ignored", env=settings.env, hosts=sorted(hosts))
        return set()
    return hosts


def effective_internal_services(settings: Settings) -> frozenset[str]:
    """``NETGUARD_INTERNAL_SERVICES`` as a lowercase set of exact ``host:port`` pairs."""
    return frozenset(e.strip().lower() for e in settings.netguard_internal_services if e.strip())


def make_http_client(
    settings: Settings,
    *,
    timeout_s: float | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    max_bytes: int | None = None,
    allow_internal: bool = False,
) -> httpx.AsyncClient:
    """The only sanctioned way for services to build an outbound HTTP client.

    ``allow_internal=True`` (catalog-source fetching only) makes the client honour
    ``NETGUARD_INTERNAL_SERVICES``; every other client never reaches internal services.
    """
    allow = effective_allow_hosts(settings)
    internal = effective_internal_services(settings) if allow_internal else frozenset()
    timeout = settings.http_timeout_s if timeout_s is None else timeout_s
    return GuardedClient(
        allow_hosts=allow,
        max_bytes=settings.http_max_bytes if max_bytes is None else max_bytes,
        total_timeout_s=timeout,
        internal=internal,
        transport=transport
        if transport is not None
        else GuardedTransport(allow, internal=internal),
        timeout=timeout,
        headers={"User-Agent": USER_AGENT},
    )
