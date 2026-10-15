from datetime import UTC, datetime

import pytest
from newsagent.contracts.topics import (
    ReportSchedule,
    SourceSpec,
    TopicProfile,
    fetch_every_s,
    next_report_after,
    parse_report_every,
    report_period_s,
)
from pydantic import ValidationError

NOW = datetime(2026, 10, 14, 12, 0, tzinfo=UTC)


@pytest.mark.parametrize("v,period", [("15m", 900), ("2h", 7200), ("7d", 604800)])
def test_interval_ok(v, period):
    s = parse_report_every(v)
    assert s.kind == "interval"
    assert report_period_s(s, "Europe/Rome", NOW) == period


@pytest.mark.parametrize(
    "v", ["14m", "8d", "0h", "2x", "", "cron:61 * * * *", "cron:* * * *", "15m\n", "١٥m", " 15m"]
)
def test_invalid(v):
    with pytest.raises(ValueError):
        parse_report_every(v)


def test_cron_ok():
    s = parse_report_every("cron:0 8 * * *")
    assert s.kind == "cron" and s.cron == "0 8 * * *" and s.period_s is None
    assert report_period_s(s, "Europe/Rome", NOW) == 86400


def test_schedule_consistency():
    with pytest.raises(ValidationError):
        ReportSchedule(kind="interval", period_s=None, cron=None)
    with pytest.raises(ValidationError):
        ReportSchedule(kind="cron", period_s=None, cron=None)


def test_fetch_every_clamped():
    assert fetch_every_s(parse_report_every("15m"), "UTC", NOW) == 900
    assert fetch_every_s(parse_report_every("2h"), "UTC", NOW) == 1800
    assert fetch_every_s(parse_report_every("1d"), "UTC", NOW) == 3600


def test_cron_next_in_tz_across_dst():
    s = parse_report_every("cron:0 8 * * *")
    nxt = next_report_after(s, "Europe/Rome", datetime(2026, 10, 24, 12, 0, tzinfo=UTC))
    assert nxt == datetime(2026, 10, 25, 7, 0, tzinfo=UTC)
    assert nxt.utcoffset().total_seconds() == 0


def test_cron_next_strictly_after():
    s = parse_report_every("cron:0 8 * * *")
    at = datetime(2026, 10, 14, 6, 0, tzinfo=UTC)  # 08:00 Rome (CEST)
    assert next_report_after(s, "Europe/Rome", at) == datetime(2026, 10, 15, 6, 0, tzinfo=UTC)


def test_interval_next():
    s = parse_report_every("2h")
    assert next_report_after(s, "UTC", NOW) == datetime(2026, 10, 14, 14, 0, tzinfo=UTC)


def profile(**over):
    data = {
        "description": "Fed policy.",
        "languages": ["en"],
        "queries": {"en": ["fed rates", "fomc", "powell"]},
        "keywords_must_any": ["fed", "fomc", "powell", "rates", "inflation"],
        "entities": ["Federal Reserve", "SPY"],
        "domains": ["macro"],
        "source_ids": ["ecb-press"],
        "proposed_feeds": [],
        "search_providers": ["google_news"],
        "trusted_domains": [],
    }
    data.update(over)
    return TopicProfile.model_validate(data)


def test_profile_ok():
    assert profile().languages == ["en"]


def test_profile_description_capped():
    assert len(profile(description="d" * 500).description) == 500
    with pytest.raises(ValidationError):
        profile(description="d" * 501)


@pytest.mark.parametrize(
    "over,match",
    [
        ({"queries": {"en": [f"query {i}" for i in range(9)]}}, "3-8 entries"),
        ({"queries": {"en": ["fed rates", "fomc"]}}, "3-8 entries"),
        ({"queries": {"en": ["a", "bb", "ccc"]}}, "2-80 characters"),
        ({"keywords_must_any": ["ai", "fomc", "powell", "rates", "inflation"]}, "at least 3"),
        ({"keywords_must_any": ["fed", "fomc"]}, "at least 5"),
        ({"keywords_must_any": [f"kw{i}" for i in range(21)]}, "at most 20"),
        ({"entities": [f"ENT{i}" for i in range(11)]}, "at most 10 entities"),
        ({"entities": ["x" * 81]}, "exceeds 80"),
        ({"source_ids": [f"s{i}" for i in range(16)]}, "at most 15"),
        ({"proposed_feeds": [f"https://e.com/{i}.xml" for i in range(6)]}, "at most 5"),
        ({"extra_field": 1}, "Extra inputs"),
    ],
)
def test_profile_limits(over, match):
    with pytest.raises(ValidationError, match=match):
        profile(**over)


def test_entities_accepted_and_normalized():
    p = profile(entities=["SPY", "nvidia", "Fed", "3M", "Federal Reserve"])
    assert p.entities == ["SPY", "nvidia", "Fed", "3M", "Federal Reserve"]
    assert profile(entities=["SPY", "spy", " SPY ", ""]).entities == ["SPY"]
    assert profile(entities=["  Fed  "]).entities == ["Fed"]


def test_invalid_timezone():
    s = parse_report_every("2h")
    for fn in (report_period_s, fetch_every_s, next_report_after):
        with pytest.raises(ValueError, match="unknown timezone"):
            fn(s, "Mars/Olympus", NOW)
    c = parse_report_every("cron:0 8 * * *")
    with pytest.raises(ValueError, match="unknown timezone"):
        next_report_after(c, "Mars/Olympus", NOW)


def test_profile_query_language_must_be_declared():
    with pytest.raises(ValidationError):
        profile(queries={"it": ["uno due", "tre", "quattro"]})
    with pytest.raises(ValidationError):
        profile(languages=["en", "it"], queries={"en": ["fed rates", "fomc", "powell"]})
    with pytest.raises(ValidationError):
        profile(languages=[])


def test_query_length_bounds():
    with pytest.raises(ValidationError):
        profile(queries={"en": ["x" * 81, "fomc", "powell"]})


def test_source_spec():
    s = SourceSpec(
        id="ecb-press",
        name="ECB",
        domain="ecb.europa.eu",
        family="institution",
        authority="official",
        access="rss",
        provider="rss",
        config={"url": "https://x"},
        languages=["en"],
        tags=["macro"],
        min_interval_s=1800,
    )
    assert s.status == "active" and s.verified is None
    with pytest.raises(ValidationError):
        SourceSpec(**{**s.model_dump(), "min_interval_s": 30})
    with pytest.raises(ValidationError):
        SourceSpec(**{**s.model_dump(), "bogus": 1})
