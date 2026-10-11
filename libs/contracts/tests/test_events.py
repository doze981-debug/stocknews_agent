from datetime import UTC, datetime, timedelta, timezone

import pytest
from newsagent.contracts import streams
from newsagent.contracts.events import (
    AlertCandidate,
    DeadLetter,
    EnrichedArticle,
    Entity,
    FetchJob,
    RawArticle,
    TopicLink,
)
from pydantic import ValidationError

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def make_raw(**over) -> RawArticle:
    data = {
        "article_id": "a" * 32,
        "topic_ids": ["fed-rates"],
        "provider": "rss",
        "source_domain": "example.com",
        "url": "https://example.com/news/1",
        "title": "Fed holds rates",
        "summary": None,
        "published_at": None,
        "ingested_at": NOW,
        "provider_payload": {"k": 1},
    }
    data.update(over)
    return RawArticle(**data)


def make_enriched(**over) -> EnrichedArticle:
    data = {
        "raw": make_raw(),
        "cluster_id": "c1",
        "is_canonical": True,
        "lang": "en",
        "body_text": "text",
        "entities": [Entity(type="ticker", value="SPY", confidence=0.9)],
        "relevance": {"fed-rates": 0.8},
        "sentiment": 0.2,
        "enrichment_version": "none",
        "enriched_at": NOW,
    }
    data.update(over)
    return EnrichedArticle(**data)


def test_stream_names():
    assert streams.JOBS == "news.jobs"
    assert streams.RAW == "news.raw"
    assert streams.LINKS == "news.links"
    assert streams.ENRICHED == "news.enriched"
    assert streams.ALERTS == "news.alerts"
    assert streams.DLQ == "news.dlq"
    for name in (streams.JOBS, streams.RAW, streams.LINKS, streams.ENRICHED, streams.ALERTS):
        assert streams.maxlen_for(name) == 10_000
    assert streams.maxlen_for(streams.DLQ) == 100_000


def test_raw_article_roundtrip():
    a = make_raw()
    assert RawArticle.model_validate_json(a.model_dump_json()) == a


def test_enriched_roundtrip_embeds_raw():
    e = make_enriched()
    assert EnrichedArticle.model_validate_json(e.model_dump_json()) == e


def test_naive_datetime_rejected():
    with pytest.raises(ValidationError):
        make_raw(ingested_at=datetime(2026, 1, 1))
    with pytest.raises(ValidationError):
        make_raw(published_at=datetime(2026, 1, 1))


def test_datetime_normalized_to_utc():
    tz = timezone(timedelta(hours=2))
    a = make_raw(ingested_at=datetime(2026, 1, 1, 14, 0, tzinfo=tz))
    assert a.ingested_at == NOW
    assert a.ingested_at.utcoffset() == timedelta(0)


def test_extra_field_rejected():
    with pytest.raises(ValidationError):
        make_raw(unexpected="x")


def test_schema_version_mismatch_rejected():
    payload = make_raw().model_dump(mode="json")
    payload["schema_version"] = 2
    with pytest.raises(ValidationError):
        RawArticle.model_validate(payload)


def test_frozen():
    a = make_raw()
    with pytest.raises(ValidationError):
        a.title = "x"


def test_enriched_bounds():
    with pytest.raises(ValidationError):
        make_enriched(sentiment=1.5)
    with pytest.raises(ValidationError):
        make_enriched(sentiment=-1.5)
    with pytest.raises(ValidationError):
        make_enriched(relevance={"t": -0.1})
    with pytest.raises(ValidationError):
        make_enriched(relevance={"t": 1.1})
    with pytest.raises(ValidationError):
        Entity(type="org", value="X", confidence=1.2)
    with pytest.raises(ValidationError):
        Entity(type="org", value="X", confidence=-0.1)
    make_enriched(sentiment=None, relevance={"t": 0.0, "u": 1.0})


def test_other_events_roundtrip():
    events = [
        FetchJob(job_id="j1", topic_id="t", provider="rss", params={"a": 1}, requested_at=NOW),
        TopicLink(article_id="a" * 32, topic_id="t", linked_at=NOW),
        AlertCandidate(
            article_id="a" * 32,
            topic_id="t",
            tenant="me",
            title="T",
            url="https://example.com/x",
            relevance=0.9,
            cluster_id="c1",
            enriched_at=NOW,
        ),
        DeadLetter(
            stream="news.raw",
            message_id="1-0",
            payload={"data": "x"},
            error="boom",
            attempts=5,
            failed_at=NOW,
        ),
    ]
    for ev in events:
        assert type(ev).model_validate_json(ev.model_dump_json()) == ev
        assert ev.schema_version == 1
        with pytest.raises(ValidationError):
            type(ev).model_validate({**ev.model_dump(mode="json"), "schema_version": 2})
