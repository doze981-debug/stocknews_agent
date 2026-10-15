"""One strict date parser for every provider that reads free-form dates (sitemap, scrape,
eur-lex): a date missing its year, month or day is unknown (None), never completed with
today's values. Results are UTC-aware; a date without a timezone is taken as UTC."""

import re
from datetime import UTC, datetime

from dateutil import parser as dateparser

# Two distinct defaults: a field that differs between the two parses was absent from the text.
_SENTINEL_A = datetime(1001, 1, 1)
_SENTINEL_B = datetime(1002, 2, 2)
_YEAR = re.compile(r"%[Yy]")
_MONTH = re.compile(r"%[mbB]")
_DAY = re.compile(r"%d")


def _utc(dt: datetime) -> datetime | None:
    try:
        return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)
    except (ValueError, OverflowError):
        return None


def parse_date_strict(value: str | None, fmt: str | None = None) -> datetime | None:
    """Full calendar date (year, month and day) or None.

    With `fmt` the text is read with strptime, and the format itself must name a year, a month
    and a day. Otherwise ISO 8601 is tried first, then dateutil; '2026', '2026-10' or '10 Oct'
    give None.
    """
    if not value or not value.strip():
        return None
    text = value.strip()
    try:
        if fmt:
            if not (_YEAR.search(fmt) and _MONTH.search(fmt) and _DAY.search(fmt)):
                return None  # strptime would silently default to 1900-01-01
            return _utc(datetime.strptime(text, fmt))
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            a = dateparser.parse(text, default=_SENTINEL_A)
            b = dateparser.parse(text, default=_SENTINEL_B)
            if (a.year, a.month, a.day) != (b.year, b.month, b.day):
                return None  # partial date: never inherit today's (or a default) year/month/day
            dt = a
    except (ValueError, OverflowError, TypeError):
        return None
    return _utc(dt)
