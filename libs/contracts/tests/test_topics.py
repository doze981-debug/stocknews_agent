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


@pytest.mark.parametrize("v", ["14m", "8d", "0h", "2x", "", "cron:61 * * * *", "cron:* * * *"])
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


def test_profile_limits():
    with pytest.raises(ValidationError):
        profile(queries={"en": [f"query {i}" for i in range(9)]})
    with pytest.raises(ValidationError):
        profile(queries={"en": ["a", "bb"]})  # fewer than 3 / too short
    with pytest.raises(ValidationError):
        profile(keywords_must_any=["ai", "fomc", "powell", "rates", "inflation"])
    with pytest.raises(ValidationError):
        profile(keywords_must_any=["fed", "fomc"])
    with pytest.raises(ValidationError):
        profile(entities=["spy"])
    with pytest.raises(ValidationError):
        profile(entities=[f"ENT{i}" for i in range(11)])
    with pytest.raises(ValidationError):
        profile(source_ids=[f"s{i}" for i in range(16)])
    with pytest.raises(ValidationError):
        profile(proposed_feeds=[f"https://e.com/{i}.xml" for i in range(6)])
    with pytest.raises(ValidationError):
        profile(extra_field=1)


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
