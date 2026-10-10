from newsagent.contracts.config import TopicConfig
from newsagent.enricher.prefilter import candidate_topics, keyword_scores


def topic(id, **kw):
    base = {
        "id": id,
        "tenant": "t",
        "description": "d",
        "queries": [],
        "languages": ["en"],
        "schedule": "*/15 * * * *",
        "alert_threshold": 0.8,
        "alerts_per_hour": 3,
        "digest_min_relevance": 0.5,
    }
    base.update(kw)
    return TopicConfig(**base)


def test_keyword_word_boundary():
    t = topic("macro", keywords_must_any=["Fed"])
    assert keyword_scores("federated learning news", [t]) == {"macro": 0}
    assert keyword_scores("The Fed holds rates", [t]) == {"macro": 1}
    assert keyword_scores("the fed holds rates", [t]) == {"macro": 1}


def test_entity_case_sensitive():
    t = topic("etf", entities=["SPY"])
    assert keyword_scores("SPY rallies", [t]) == {"etf": 1}
    assert keyword_scores("a spy novel", [t]) == {"etf": 0}


def test_distinct_terms_counted_and_queries_included():
    t = topic("m", queries=["interest rates"], keywords_must_any=["Interest Rates", "inflation"])
    text = "Interest rates up; interest rates again; inflation too"
    assert keyword_scores(text, [t]) == {"m": 2}


def test_empty_text_all_zero():
    ts = [topic("a", keywords_must_any=["x"]), topic("b", entities=["Y"])]
    assert keyword_scores("", ts) == {"a": 0, "b": 0}


def test_trusted_domain_candidate():
    a = topic("a", trusted_domains=["reuters.com"])
    b = topic("b")
    c = topic("c")
    scores = {"a": 0, "b": 0, "c": 2}
    assert candidate_topics(scores, "www.Reuters.com", [a, b, c]) == ["a", "c"]
    assert candidate_topics(scores, "sub.reuters.com", [a, b, c]) == ["c"]
