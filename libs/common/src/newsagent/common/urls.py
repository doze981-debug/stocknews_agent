"""URL canonicalization and stable article identifiers."""

import hashlib
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

_TRACKING_PARAMS = frozenset({"fbclid", "gclid", "ref"})
_TRACKING_PREFIX = "utm_"
_DEFAULT_PORTS = {"http": 80, "https": 443}


def _split(url: str):
    parts = urlsplit(url.strip())
    scheme = parts.scheme.lower()
    if scheme not in _DEFAULT_PORTS:
        raise ValueError(f"unsupported URL scheme: {parts.scheme!r}")
    host = parts.hostname  # already lowercased, brackets stripped
    if not host:
        raise ValueError("URL has no host")
    return parts, scheme, host


def _strip_www(host: str) -> str:
    return host.removeprefix("www.")


def canonicalize_url(url: str) -> str:
    """Return a canonical form of an http(s) URL.

    Lowercases scheme/host, strips ``www.``, default ports, fragment, tracking
    params (``utm_*``, ``fbclid``, ``gclid``, ``ref``) and trailing slash on
    non-root paths; sorts query params by key. Raises ValueError for other
    schemes or a missing host.
    """
    parts, scheme, host = _split(url)
    host = _strip_www(host)
    if ":" in host:  # IPv6 literal
        host = f"[{host}]"
    port = parts.port
    netloc = host if port is None or port == _DEFAULT_PORTS[scheme] else f"{host}:{port}"

    path = parts.path or "/"
    if len(path) > 1:
        path = path.rstrip("/") or "/"

    pairs = [
        (k, v)
        for k, v in parse_qsl(parts.query, keep_blank_values=True)
        if not k.lower().startswith(_TRACKING_PREFIX) and k.lower() not in _TRACKING_PARAMS
    ]
    pairs.sort(key=lambda kv: kv[0])  # stable: repeated keys keep their order
    query = urlencode(pairs, quote_via=quote)
    return urlunsplit((scheme, netloc, path, query, ""))


def article_id_for(canonical_url: str) -> str:
    return hashlib.sha256(canonical_url.encode("utf-8")).hexdigest()[:32]


def source_domain(url: str) -> str:
    """Host without a leading ``www.``."""
    _, _, host = _split(url)
    return _strip_www(host)
