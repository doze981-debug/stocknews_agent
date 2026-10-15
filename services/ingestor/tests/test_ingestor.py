from datetime import UTC, datetime, timedelta

import fakeredis
import httpx
import pytest
from newsagent.common.circuit import CircuitBreaker
from newsagent.common.metrics import ARTICLES_FETCHED, DEDUP_EXACT, PROVIDER_ERRORS
from newsagent.contracts.config import TenantConfig, TopicConfig, TopicsConfig
from newsagent.contracts.events import FetchJob, RawArticle, TopicLink
from newsagent.contracts.streams import LINKS, RAW
from newsagent.ingestor.service import Ingestor
from newsagent.plugins.provider import ProviderError, ProviderItem

NOW = datetime(2026, 10, 10, 12, 0, tzinfo=UTC)


class FakeBus:
    def __init__(self) -> None:
        self.published: list[tuple[str, object]] = []

    async def publish(self, stream: str, event) -> str:
        self.published.append((stream, event))
        return "0-1"

    def on(self, stream: str) -> list:
        return [e for s, e in self.published if s == stream]


class FakeProvider:
    name = "fake"

    def __init__(self, items=None, error: Exception | None = None) -> None:
        self.items = items or []
        self.error = error
        self.calls = 0

    async def fetch(self, topic, params, http):
        self.calls += 1
        if self.error:
            raise self.error
        return list(self.items)


def _topic(tid: str) -> TopicConfig:
    return TopicConfig(
        id=tid,
        tenant="x",
        description="d",
        queries=["q"],
        languages=["en"],
        schedule="*/15 * * * *",
        alert_threshold=0.8,
        alerts_per_hour=3,
        digest_min_relevance=0.5,
    )


@pytest.fixture
def config() -> TopicsConfig:
    tenant = TenantConfig.model_validate({"id": "x", "alert_channels": []})
    return TopicsConfig(tenants=[tenant], topics=[_topic("t1"), _topic("t2")])


@pytest.fixture
async def redis():
    r = fakeredis.FakeAsyncRedis(decode_responses=True)
    yield r
    await r.aclose()


@pytest.fixture
def bus() -> FakeBus:
    return FakeBus()


@pytest.fixture
async def http():
    async with httpx.AsyncClient() as client:
        yield client


@pytest.fixture
def make(bus, redis, http):
    def _make(_bus, _redis, config, provider) -> Ingestor:
        return Ingestor(_bus, _redis, lambda: config, {"fake": provider}, http, clock=lambda: NOW)

    return _make


def job(topic_id="t1", provider="fake") -> dict:
    return FetchJob(
        job_id="j1", topic_id=topic_id, provider=provider, params={}, requested_at=NOW
    ).model_dump(mode="json")


def item(url="https://example.com/a?utm_source=x", title="Hello", **kw) -> ProviderItem:
    return ProviderItem(url=url, title=title, **kw)


async def test_new_article_published_once(bus, redis, config, make):
    ing = make(bus, redis, config, FakeProvider([item(payload={"k": 1})]))
    before = ARTICLES_FETCHED.labels("fake")._value.get()
    await ing.handle_job(job())
    await ing.handle_job(job())
    raws = bus.on(RAW)
    assert len(raws) == 1
    raw = raws[0]
    assert isinstance(raw, RawArticle)
    assert raw.topic_ids == ["t1"]
    assert str(raw.url) == "https://example.com/a"
    assert raw.source_domain == "example.com"
    assert raw.provider == "fake"
    assert raw.provider_payload == {"k": 1}
    assert bus.on(LINKS) == []
    assert ARTICLES_FETCHED.labels("fake")._value.get() - before == 2


async def test_exact_duplicate_increments_metric(bus, redis, config, make):
    ing = make(bus, redis, config, FakeProvider([item()]))
    await ing.handle_job(job())
    before = DEDUP_EXACT._value.get()
    await ing.handle_job(job())
    assert DEDUP_EXACT._value.get() - before == 1
    assert await redis.ttl(f"seen:{bus.on(RAW)[0].article_id}") > 0


async def test_second_topic_emits_topic_link(bus, redis, config, make):
    ing = make(bus, redis, config, FakeProvider([item()]))
    await ing.handle_job(job("t1"))
    await ing.handle_job(job("t2"))
    assert len(bus.on(RAW)) == 1
    links = bus.on(LINKS)
    assert len(links) == 1
    link = links[0]
    assert isinstance(link, TopicLink)
    assert link.topic_id == "t2"
    assert link.article_id == bus.on(RAW)[0].article_id
    assert link.linked_at == NOW


async def test_provider_error_records_failure_no_raise(bus, redis, config, make):
    ing = make(bus, redis, config, FakeProvider(error=ProviderError("boom")))
    before = PROVIDER_ERRORS.labels("fake")._value.get()
    await ing.handle_job(job())
    assert PROVIDER_ERRORS.labels("fake")._value.get() - before == 1
    assert await redis.get("cb:fake:fails") == "1"
    assert bus.published == []


async def test_unexpected_exception_also_swallowed(bus, redis, config, make):
    ing = make(bus, redis, config, FakeProvider(error=RuntimeError("bug")))
    await ing.handle_job(job())
    assert await redis.get("cb:fake:fails") == "1"


async def test_success_resets_failures(bus, redis, config, make):
    await redis.set("cb:fake:fails", "3")
    ing = make(bus, redis, config, FakeProvider([item()]))
    await ing.handle_job(job())
    assert await redis.get("cb:fake:fails") is None


async def test_breaker_open_skips_fetch(bus, redis, config, make):
    breaker = CircuitBreaker(redis, "fake", threshold=1)
    await breaker.record_failure()
    provider = FakeProvider([item()])
    await make(bus, redis, config, provider).handle_job(job())
    assert provider.calls == 0
    assert bus.published == []


async def test_unknown_topic_or_provider_is_ignored(bus, redis, config, make):
    provider = FakeProvider([item()])
    ing = make(bus, redis, config, provider)
    await ing.handle_job(job(topic_id="nope"))
    await ing.handle_job(job(provider="nope"))
    assert provider.calls == 0
    assert bus.published == []


async def test_invalid_job_raises_validation_error(bus, redis, config, make):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        await make(bus, redis, config, FakeProvider()).handle_job({"job_id": "x"})


async def test_empty_title_and_bad_url_skipped(bus, redis, config, make):
    items = [
        item(title=""),
        item(title="   "),
        item(url="javascript:x"),
        item(url="https://example.com/ok", title="Fine"),
    ]
    ing = make(bus, redis, config, FakeProvider(items))
    await ing.handle_job(job())
    raws = bus.on(RAW)
    assert [r.title for r in raws] == ["Fine"]


async def test_ingested_at_from_clock_not_published_at(bus, redis, config, make):
    published = NOW - timedelta(days=3)
    ing = make(bus, redis, config, FakeProvider([item(published_at=published)]))
    await ing.handle_job(job())
    raw = bus.on(RAW)[0]
    assert raw.ingested_at == NOW
    assert raw.published_at == published


def test_main_module_importable():
    import newsagent.ingestor.__main__ as m

    assert callable(m.main)


class FlakyBus(FakeBus):
    def __init__(self) -> None:
        super().__init__()
        self.fail_next = True

    async def publish(self, stream: str, event) -> str:
        if self.fail_next:
            self.fail_next = False
            raise ConnectionError("redis down")
        return await super().publish(stream, event)


async def test_publish_failure_rolls_back_seen_and_retry_publishes(redis, config, make):
    bus = FlakyBus()
    ing = make(bus, redis, config, FakeProvider([item()]))
    with pytest.raises(ConnectionError):
        await ing.handle_job(job())
    assert bus.published == []
    await ing.handle_job(job())  # redelivery
    assert len(bus.on(RAW)) == 1
    assert bus.on(LINKS) == []


async def test_naive_published_at_skipped_rest_of_batch_published(bus, redis, config, make):
    bad = ProviderItem.model_construct(
        url="https://example.com/bad",
        title="Bad",
        summary=None,
        published_at=datetime(2026, 1, 1),  # naive
        payload={},
    )
    ing = make(bus, redis, config, FakeProvider([bad, item(title="Good")]))
    await ing.handle_job(job())
    assert [r.title for r in bus.on(RAW)] == ["Good"]
    assert await redis.keys("seen:*") != []
    assert len(await redis.keys("seen:*")) == 1  # the bad item was never marked seen


async def test_seen_ttl_is_fixed_window(bus, redis, config, make):
    ing = make(bus, redis, config, FakeProvider([item()]))
    await ing.handle_job(job("t1"))
    key = f"seen:{bus.on(RAW)[0].article_id}"
    await redis.expire(key, 1000)
    await ing.handle_job(job("t2"))
    assert 0 < await redis.ttl(key) <= 1000  # not refreshed to 7 days


async def test_configured_limit_uses_rate_limit_key(bus, redis, config, make):
    from newsagent.contracts.config import ProviderLimit

    config = config.model_copy(
        update={"provider_limits": {"fake": ProviderLimit(rate_per_minute=60, burst=2)}}
    )
    ing = make(bus, redis, config, FakeProvider([item()]))
    await ing.handle_job(job())
    assert await redis.exists("rl:fake") == 1
