"""Full-text extraction and language detection."""

import asyncio
import logging

import httpx
import trafilatura
from py3langid import classify

log = logging.getLogger(__name__)

MIN_LANG_CHARS = 20


async def fetch_fulltext(http: httpx.AsyncClient, url: str, timeout_s: float = 15) -> str | None:
    """Download `url` and extract the main text; any failure yields None (no retries)."""
    try:
        resp = await http.get(url, timeout=timeout_s, follow_redirects=True)
        if not resp.is_success:
            return None
        ctype = resp.headers.get("content-type", "").lower()
        if "html" not in ctype:
            return None
        text = await asyncio.to_thread(
            trafilatura.extract, resp.text, include_comments=False, include_tables=False
        )
        return text or None
    except Exception as exc:  # noqa: BLE001 - full-text is best effort
        log.debug("fulltext failed for %s: %r", url, exc)
        return None


def detect_lang(text: str) -> str | None:
    text = text.strip()
    if len(text) < MIN_LANG_CHARS:
        return None
    return classify(text)[0]
