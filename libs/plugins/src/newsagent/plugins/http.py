import httpx
from newsagent.plugins.provider import ProviderError
from tenacity import (
    AsyncRetrying,
    RetryError,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

MAX_ATTEMPTS = 4
# Module-level so tests can replace it with `wait_none()`.
_wait = wait_exponential_jitter(initial=1, max=30)


class _Retryable(Exception):
    def __init__(self, status: int) -> None:
        super().__init__(f"HTTP {status}")
        self.status = status


def _safe_url(url: str) -> str:
    return str(httpx.URL(url).copy_with(query=None, fragment=None, userinfo=b""))


async def get_with_retry(http: httpx.AsyncClient, url: str, **kw) -> httpx.Response:
    safe = _safe_url(url)
    retrying = AsyncRetrying(
        retry=retry_if_exception_type((httpx.TransportError, _Retryable)),
        stop=stop_after_attempt(MAX_ATTEMPTS),
        wait=_wait,
        reraise=False,
    )
    try:
        async for attempt in retrying:
            with attempt:
                resp = await http.get(url, **kw)
                if resp.status_code == 429 or resp.status_code >= 500:
                    raise _Retryable(resp.status_code)
    except RetryError as e:
        cause = e.last_attempt.exception()
        detail = f"HTTP {cause.status}" if isinstance(cause, _Retryable) else repr(cause)
        raise ProviderError(f"GET {safe} failed after {MAX_ATTEMPTS} attempts: {detail}") from cause
    if resp.status_code >= 400:
        raise ProviderError(f"GET {safe} failed: HTTP {resp.status_code}")
    return resp
