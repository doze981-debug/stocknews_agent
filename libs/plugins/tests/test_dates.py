from datetime import UTC, datetime, timedelta, timezone

import pytest
from newsagent.plugins.dates import parse_date_strict


@pytest.mark.parametrize(
    "text",
    ["2026", "2026-10", "10 Oct", "Oct 3", "October 2026", "Friday", "", "   ", None, "garbage"],
)
def test_partial_or_bad_dates_are_unknown(text):
    assert parse_date_strict(text) is None


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("2026-10-03", datetime(2026, 10, 3, tzinfo=UTC)),
        ("2026-10-03T08:30:00+02:00", datetime(2026, 10, 3, 6, 30, tzinfo=UTC)),
        ("2026-10-03T08:30Z", datetime(2026, 10, 3, 8, 30, tzinfo=UTC)),
        ("3 Oct 2026", datetime(2026, 10, 3, tzinfo=UTC)),
        ("Sat, 03 Oct 2026 10:00:00 GMT", datetime(2026, 10, 3, 10, tzinfo=UTC)),
    ],
)
def test_full_dates_are_utc_aware(text, expected):
    got = parse_date_strict(text)
    assert got == expected and got.utcoffset() == timedelta(0)


def test_explicit_format_needs_year_month_and_day():
    assert parse_date_strict("03/10/2026", "%d/%m/%Y") == datetime(2026, 10, 3, tzinfo=UTC)
    assert parse_date_strict("10 Oct", "%d %b") is None
    assert parse_date_strict("2026-10", "%Y-%m") is None
    assert parse_date_strict("not a date", "%d/%m/%Y") is None


def test_aware_input_converted():
    tz = timezone(timedelta(hours=-5))
    assert parse_date_strict(datetime(2026, 1, 1, 20, tzinfo=tz).isoformat()) == datetime(
        2026, 1, 2, 1, tzinfo=UTC
    )
