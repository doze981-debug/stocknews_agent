"""Pure report helpers: score, section mapping, summary validation, Telegram chunking."""

import html
import json
import re
from typing import Literal

Section = Literal["official", "research", "press", "filing"]

# Spec 6.4: weight of the source's authority tier (search-provider articles count as press).
AUTHORITY_WEIGHTS: dict[str, float] = {
    "official": 1.0,
    "research": 0.9,
    "press": 0.7,
    "aggregator": 0.5,
}
DEFAULT_AUTHORITY = "press"

# Catalog family -> report section (display order of SECTIONS).
_FAMILY_SECTION: dict[str, Section] = {
    "institution": "official",
    "research": "research",
    "press": "press",
    "filing": "filing",
}
SECTIONS: tuple[Section, ...] = ("official", "research", "press", "filing")

_CITATION_RE = re.compile(r"\s*\[(\d+)\]")


def score(relevance: float, authority: str, age_h: float, half_life_h: float) -> float:
    """relevance × w_auth × 2^(−age_h / half_life_h); unknown authority counts as press."""
    if half_life_h <= 0:
        raise ValueError("half_life_h must be positive")
    weight = AUTHORITY_WEIGHTS.get(authority, AUTHORITY_WEIGHTS[DEFAULT_AUTHORITY])
    return relevance * weight * 2 ** (-max(0.0, age_h) / half_life_h)


def section_for(family: str | None) -> Section:
    return _FAMILY_SECTION.get(family or "", "press")


def validate_summary(text: str | None, n_items: int) -> str | None:
    """The LLM summary, or None when unusable.

    Rejected: empty text, parseable JSON, text starting with `{` or `[`. Citations `[n]` with
    `n` outside `1..n_items` are removed (with the whitespace before them).
    """
    if text is None:
        return None
    text = text.strip()
    if not text or text[0] in "{[":
        return None
    try:
        json.loads(text)
    except ValueError:
        pass
    else:
        return None

    def _fix(m: re.Match[str]) -> str:
        return m.group(0) if 1 <= int(m.group(1)) <= n_items else ""

    text = _CITATION_RE.sub(_fix, text).strip()
    return text or None


def split_for_telegram(text: str, limit: int) -> list[str]:
    """Split on line boundaries so that each chunk, once HTML-escaped (as TelegramNotifier
    sends it), fits in `limit` characters. "\\n".join(chunks) == text unless a single line
    had to be hard-split."""
    chunks: list[str] = []
    current: list[str] = []
    size = 0
    for line in text.split("\n"):
        cost = len(html.escape(line))
        sep = 1 if current else 0
        if current and size + sep + cost > limit:
            chunks.append("\n".join(current))
            current, size, sep = [], 0, 0
        if cost > limit:  # a single overlong line: hard split it
            chunks.extend(_hard_split(line, limit))
            continue
        current.append(line)
        size += sep + cost
    if current or not chunks:
        chunks.append("\n".join(current))
    return chunks


def _hard_split(line: str, limit: int) -> list[str]:
    pieces: list[str] = []
    buf = ""
    for ch in line:
        if len(html.escape(buf + ch)) > limit:
            pieces.append(buf)
            buf = ""
        buf += ch
    if buf:
        pieces.append(buf)
    return pieces
