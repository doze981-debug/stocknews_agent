from datetime import UTC, datetime

import pytest
from newsagent.contracts import streams
from newsagent.contracts.events import (
    FetchJobV2,
    ProfileRequest,
    RawArticle,
    ReportRequest,
    TopicEvent,
    TopicLink,
    parse_fetch_job,
)
from pydantic import ValidationError

NOW = datetime(2026, 10, 14, 12, 0, tzinfo=UTC)


def test_fetchjob_v1_compat():
    j = parse_fetch_job(
        {"job_id": "j", "topic_id": "t", "provider": "rss", "params": {}, "requested_at": NOW}
    )
    assert isinstance(j, FetchJobV2)
    assert j.topic_ids == ["t"] and j.source_id is None and j.schema_version == 2


def test_fetchjob_v2():
    j = parse_fetch_job(
        {
            "schema_version": 2,
            "job_id": "j",
            "provider": "rss",
            "source_id": "s",
            "topic_ids": ["a", "b"],
            "params": {},
            "requested_at": NOW,
        }
    )
    assert j.topic_ids == ["a", "b"]


def test_fetchjob_v2_requires_topics():
    with pytest.raises(ValidationError):
        FetchJobV2(
            job_id="j", provider="rss", source_id=None, topic_ids=[], params={}, requested_at=NOW
        )


def test_rawarticle_old_payload_still_valid():
    r = RawArticle.model_validate(
        {
            "article_id": "a" * 32,
            "topic_ids": ["t"],
            "provider": "rss",
            "source_domain": "e.com",
            "url": "https://e.com/1",
            "title": "x",
            "summary": None,
            "published_at": None,
            "ingested_at": NOW,
            "provider_payload": {},
        }
    )
    assert r.profile_versions == {}


def test_toplink_profile_version():
    assert TopicLink(article_id="a", topic_id="t", linked_at=NOW).profile_version is None
    assert (
        TopicLink(article_id="a", topic_id="t", linked_at=NOW, profile_version=2).profile_version
        == 2
    )


def test_new_events():
    e = TopicEvent(topic_id="t", owner_id="u", op="profile_activated", version=1, at=NOW)
    assert e.version == 1
    with pytest.raises(ValidationError):
        TopicEvent(topic_id="t", owner_id="u", op="bogus", version=None, at=NOW)
    ch = TopicEvent(topic_id=None, owner_id="u", op="channels_changed", version=None, at=NOW)
    assert TopicEvent.model_validate_json(ch.model_dump_json()) == ch
    with pytest.raises(ValidationError):  # every other op still needs a topic
        TopicEvent(topic_id=None, owner_id="u", op="updated", version=None, at=NOW)
    assert ProfileRequest(topic_id="t", reason="create", requested_at=NOW).attempt == 0
    assert ReportRequest(topic_id="t", scheduled_at=NOW).topic_id == "t"


def test_new_streams():
    for s in (streams.TOPICS, streams.PROFILE_REQUESTS, streams.REPORT_REQUESTS):
        assert streams.maxlen_for(s) == 10_000
    assert streams.TOPICS == "news.topics"
    assert streams.PROFILE_REQUESTS == "news.profile_requests"
    assert streams.REPORT_REQUESTS == "news.report_requests"
