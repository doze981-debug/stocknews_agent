from pathlib import Path

import pytest
from newsagent.contracts.config import load_topics

BASE = """
defaults:
  alert_threshold: 0.9
tenants:
  - id: me
    alert_channels: [telegram:me]
    digest: {{ cron: "0 7 * * *", tz: Europe/Rome, channels: [email:me] }}
topics:
{topics}
"""

TOPIC = """  - id: t1
    tenant: me
    description: d
    queries: [q]
    providers: { rss: { feeds: [] } }
"""


def write(tmp_path: Path, text: str) -> Path:
    p = tmp_path / "topics.yaml"
    p.write_text(text)
    return p


def make(tmp_path, topics=TOPIC, tenants_override=None, **fmt):
    text = BASE.format(topics=topics)
    if tenants_override:
        text = text.replace("telegram:me", tenants_override)
    return write(tmp_path, text)


def test_defaults_merged(tmp_path):
    topics = TOPIC + "    alert_threshold: 0.5\n"
    topics += TOPIC.replace("t1", "t2")
    cfg = load_topics(make(tmp_path, topics))
    t1, t2 = cfg.topic("t1"), cfg.topic("t2")
    assert t1.schedule == "*/15 * * * *"
    assert t1.languages == ["en"]
    assert t1.alert_threshold == 0.5  # topic wins
    assert t2.alert_threshold == 0.9  # yaml defaults win over built-in
    assert t1.alerts_per_hour == 5 and t1.digest_min_relevance == 0.5
    assert t1.priority == "normal"
    assert cfg.topics_for_tenant("me") == [t1, t2]
    assert cfg.tenant("me").digest.tz == "Europe/Rome"
    assert cfg.provider_limits["gdelt"].rate_per_minute == 12
    assert cfg.provider_limits["rss"].burst == 10


def test_provider_limits_override(tmp_path):
    text = (
        make(tmp_path).read_text()
        + "provider_limits:\n  gdelt: { rate_per_minute: 30, burst: 2 }\n"
    )
    cfg = load_topics(write(tmp_path, text))
    assert cfg.provider_limits["gdelt"].rate_per_minute == 30
    assert cfg.provider_limits["finnhub"].rate_per_minute == 50


def test_unknown_lookup_raises(tmp_path):
    cfg = load_topics(make(tmp_path))
    with pytest.raises(KeyError):
        cfg.topic("nope")
    with pytest.raises(KeyError):
        cfg.tenant("nope")


def test_unknown_tenant_rejected(tmp_path):
    with pytest.raises(ValueError, match="tenant"):
        load_topics(make(tmp_path, TOPIC.replace("tenant: me", "tenant: ghost")))


def test_duplicate_topic_id_rejected(tmp_path):
    with pytest.raises(ValueError, match="t1"):
        load_topics(make(tmp_path, TOPIC + TOPIC))


def test_unknown_provider_rejected(tmp_path):
    topics = TOPIC.replace("rss: { feeds: [] }", "rss: {}, gdelt: {}")
    with pytest.raises(ValueError, match="gdelt"):
        load_topics(make(tmp_path, topics), known_providers={"rss"})


@pytest.mark.parametrize("bad", ["slack:me", "telegram", "email:", "telegram:a b"])
def test_bad_channel_format_rejected(tmp_path, bad):
    with pytest.raises(ValueError):
        load_topics(make(tmp_path, tenants_override=bad))


def test_invalid_cron_rejected(tmp_path):
    topics = TOPIC + '    schedule: "61 * * * *"\n'
    with pytest.raises(ValueError):
        load_topics(make(tmp_path, topics))


@pytest.mark.parametrize(
    "extra",
    ["alert_threshold: 1.5", "digest_min_relevance: -0.1", "alerts_per_hour: 0"],
)
def test_range_validation(tmp_path, extra):
    with pytest.raises(ValueError):
        load_topics(make(tmp_path, TOPIC + f"    {extra}\n"))


def test_example_config_loads():
    root = Path(__file__).resolve().parents[3]
    cfg = load_topics(root / "config/topics.yaml", {"rss", "gdelt", "finnhub"})
    assert cfg.topic("fed-rates").priority == "high"


def test_typo_key_in_topic_rejected(tmp_path):
    topics = TOPIC + "    keyword_must_any: [fed]\n"
    with pytest.raises(ValueError, match="keyword_must_any"):
        load_topics(make(tmp_path, topics))


def test_typo_key_in_defaults_rejected(tmp_path):
    text = make(tmp_path).read_text().replace("defaults:\n", "defaults:\n  alert_treshold: 0.5\n")
    with pytest.raises(ValueError, match="alert_treshold"):
        load_topics(write(tmp_path, text))


def test_typo_key_in_tenant_digest_and_limits_rejected(tmp_path):
    base = make(tmp_path).read_text()
    for bad, key in (
        (
            base.replace("    alert_channels:", "    alert_chanels: []\n    alert_channels:"),
            "alert_chanels",
        ),
        (base.replace("tz: Europe/Rome", "tz: Europe/Rome, chanels: []"), "chanels"),
        (base + "provider_limits:\n  rss: { rate_per_minute: 1, burst: 1, brust: 2 }\n", "brust"),
        (base + "extra_section: 1\n", "extra_section"),
    ):
        with pytest.raises(ValueError, match=key):
            load_topics(write(tmp_path, bad))


def test_topic_config_schedule_default():
    from newsagent.contracts.config import TopicConfig

    t = TopicConfig(
        id="t",
        tenant="x",
        description="d",
        queries=["q"],
        languages=["en"],
        alert_threshold=0.8,
        alerts_per_hour=1,
        digest_min_relevance=0.5,
    )
    assert t.schedule == "*/15 * * * *"


def test_load_provider_limits_file_or_defaults(tmp_path):
    from newsagent.contracts.config import DEFAULT_PROVIDER_LIMITS, load_provider_limits

    assert load_provider_limits(tmp_path / "missing.yaml") == DEFAULT_PROVIDER_LIMITS
    text = (
        make(tmp_path).read_text()
        + "provider_limits:\n  gdelt: { rate_per_minute: 30, burst: 2 }\n"
    )
    limits = load_provider_limits(write(tmp_path, text))
    assert limits["gdelt"].rate_per_minute == 30 and limits["gdelt"].burst == 2
    assert limits["finnhub"] == DEFAULT_PROVIDER_LIMITS["finnhub"]
    assert DEFAULT_PROVIDER_LIMITS["gdelt"].rate_per_minute == 12  # defaults not mutated
