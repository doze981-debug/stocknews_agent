import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import fakeredis
import httpx
import pytest
import respx
from newsagent.common.budget import LlmBudget
from newsagent.contracts.config import TenantConfig, TopicConfig, TopicsConfig
from newsagent.contracts.events import AlertCandidate, EnrichedArticle, RawArticle
from newsagent.contracts.streams import ALERTS, ENRICHED
from newsagent.enricher.cluster import ClusterIndex
from newsagent.enricher.llm import LlmEnricher
from newsagent.enricher.service import MAX_BODY_CHARS, REENRICH_QUEUE, EnricherService
from pydantic import ValidationError

NOW = datetime(2026, 10, 10, 12, 0, tzinfo=UTC)
LONG_EN = (
    "The central bank said that it will keep interest rates unchanged for the time being. " * 3
)
LLM_OK = '{"entities":[],"relevance":{"fed":0.9,"other":0.9},"sentiment":0.1}'


class FakeBus:
    def __init__(self) -> None:
        self.published: list[tuple[str, object]] = []

    async def publish(self, stream: str, event) -> str:
        self.published.append((stream, event))
        return "0-1"

    def on(self, stream: str) -> list:
        return [e for s, e in self.published if s == stream]


def _topic(tid, kw, priority="normal", threshold=0.8) -> TopicConfig:
    return TopicConfig(
        id=tid,
        tenant="x",
        description=f"{tid} desc",
        priority=priority,
        queries=["zzzq"],
        keywords_must_any=[kw],
        languages=["en"],
        schedule="*/15 * * * *",
        alert_threshold=threshold,
        alerts_per_hour=3,
        digest_min_relevance=0.5,
    )


@pytest.fixture
def config() -> TopicsConfig:
    tenant = TenantConfig.model_validate({"id": "x", "alert_channels": []})
    return TopicsConfig(
        tenants=[tenant],
        topics=[_topic("fed", "fomc", "high"), _topic("other", "oilprice", threshold=0.95)],
    )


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
def prompt(tmp_path: Path) -> Path:
    p = tmp_path / "enrich_v1.md"
    p.write_text("{title} {text} {topics}")
    return p


def raw(aid="a1", title="FOMC holds rates", summary="s", domain="example.com") -> RawArticle:
    return RawArticle(
        article_id=aid,
        topic_ids=["fed"],
        provider="rss",
        source_domain=domain,
        url=f"https://{domain}/{aid}",
        title=title,
        summary=summary,
        published_at=None,
        ingested_at=NOW - timedelta(seconds=30),
        provider_payload={},
    )


class Spy:
    """Wraps an LlmEnricher counting enrich calls."""

    def __init__(self, llm: LlmEnricher) -> None:
        self.llm = llm
        self.calls = 0
        self.topics: list[list[str]] = []
        self.prompt_id = llm.prompt_id

    async def enrich(self, title, text, topics):
        self.calls += 1
        self.topics.append([t.id for t in topics])
        return await self.llm.enrich(title, text, topics)


def make(bus, redis, config, http, prompt, mock=LLM_OK, daily=10.0):
    budget = LlmBudget(redis, daily, clock=lambda: NOW)
    llm = Spy(LlmEnricher("openai/m1", None, prompt, budget, mock_response=mock))
    svc = EnricherService(
        bus, redis, lambda: config, http, ClusterIndex(redis), llm, budget, clock=lambda: NOW
    )
    return svc, llm, budget


@respx.mock
async def test_enrich_publishes_event_and_alert(bus, redis, config, http, prompt):
    respx.get("https://example.com/a1").respond(
        200,
        headers={"content-type": "text/html"},
        text="<html><body><article><p>"
        + "The FOMC decided today. " * 30
        + "</p></article></body></html>",
    )
    svc, llm, _ = make(bus, redis, config, http, prompt)
    await svc.handle_raw(raw().model_dump(mode="json"))
    (ev,) = bus.on(ENRICHED)
    assert isinstance(ev, EnrichedArticle)
    assert ev.enrichment_version == "llm=openai/m1;prompt=enrich_v1"
    assert ev.relevance == {"fed": 0.9}  # "other" not a candidate -> discarded
    assert llm.topics == [["fed"]]
    assert ev.is_canonical and ev.cluster_id == "a1"
    assert ev.enriched_at == NOW
    assert ev.lang == "en" and ev.body_text
    (alert,) = bus.on(ALERTS)
    assert isinstance(alert, AlertCandidate)
    assert alert.topic_id == "fed" and alert.tenant == "x" and alert.relevance == 0.9


@respx.mock
async def test_no_candidates_no_llm_call(bus, redis, config, http, prompt):
    respx.get("https://example.com/a2").respond(404)
    svc, llm, _ = make(bus, redis, config, http, prompt)
    await svc.handle_raw(raw("a2", title="Cats", summary="dogs").model_dump(mode="json"))
    assert llm.calls == 0
    (ev,) = bus.on(ENRICHED)
    assert ev.enrichment_version == "none" and ev.relevance == {} and ev.entities == []
    assert bus.on(ALERTS) == []
    assert await redis.llen(REENRICH_QUEUE) == 0


@respx.mock
async def test_llm_fail_queues_reenrich(bus, redis, config, http, prompt):
    respx.get("https://example.com/a1").respond(404)
    svc, _, _ = make(bus, redis, config, http, prompt, mock="not json")
    await svc.handle_raw(raw().model_dump(mode="json"))
    (ev,) = bus.on(ENRICHED)
    assert ev.enrichment_version == "none"
    assert await redis.llen(REENRICH_QUEUE) == 1
    queued = json.loads(await redis.lindex(REENRICH_QUEUE, 0))
    assert queued["raw"]["article_id"] == "a1"
    assert queued["lang"] == ev.lang
    assert bus.on(ALERTS) == []


@respx.mock
async def test_budget_exhausted_normal_skips_llm_no_queue(bus, redis, config, http, prompt):
    respx.get("https://example.com/a3").respond(404)
    svc, llm, budget = make(bus, redis, config, http, prompt, daily=1.0)
    await budget.add(1.0)
    r = raw("a3", title="oilprice jumps", summary="x")
    await svc.handle_raw(r.model_dump(mode="json"))
    assert llm.calls == 0
    assert bus.on(ENRICHED)[0].enrichment_version == "none"
    assert await redis.llen(REENRICH_QUEUE) == 0


@respx.mock
async def test_budget_exhausted_high_still_calls_llm(bus, redis, config, http, prompt):
    respx.get("https://example.com/a1").respond(404)
    svc, llm, budget = make(bus, redis, config, http, prompt, daily=1.0)
    await budget.add(1.0)
    await svc.handle_raw(raw().model_dump(mode="json"))
    assert llm.calls == 1


@respx.mock
async def test_alert_only_canonical_above_threshold(bus, redis, config, http, prompt):
    respx.get(url__regex=r"https://example\.com/.*").respond(404)
    mock = '{"entities":[],"relevance":{"fed":0.79,"other":0.99},"sentiment":0}'
    svc, _, _ = make(bus, redis, config, http, prompt, mock=mock)
    both = raw("b1", title="FOMC and oilprice", summary="")
    await svc.handle_raw(both.model_dump(mode="json"))
    # fed 0.79 < 0.8 ; other 0.99 >= 0.95 -> only "other"
    assert [a.topic_id for a in bus.on(ALERTS)] == ["other"]

    # near-duplicate title -> not canonical -> no new alert
    dup = raw("b2", title="FOMC and oilprice", summary="")
    await svc.handle_raw(dup.model_dump(mode="json"))
    assert len(bus.on(ENRICHED)) == 2
    assert bus.on(ENRICHED)[1].is_canonical is False
    assert bus.on(ENRICHED)[1].cluster_id == "b1"
    assert len(bus.on(ALERTS)) == 1


@respx.mock
async def test_invalid_payload_raises_validation_error(bus, redis, config, http, prompt):
    svc, _, _ = make(bus, redis, config, http, prompt)
    with pytest.raises(ValidationError):
        await svc.handle_raw({"nope": 1})


@respx.mock
async def test_reenrich_publishes_new_version(bus, redis, config, http, prompt):
    respx.get("https://example.com/a1").respond(404)
    svc, _, _ = make(bus, redis, config, http, prompt, mock="not json")
    await svc.handle_raw(raw().model_dump(mode="json"))
    cluster_before = bus.on(ENRICHED)[0].cluster_id
    # LLM recovers
    svc2, _, _ = make(bus, redis, config, http, prompt, mock=LLM_OK)
    n = await svc2.process_reenrich()
    assert n == 1
    assert await redis.llen(REENRICH_QUEUE) == 0
    ev = bus.on(ENRICHED)[-1]
    assert ev.enrichment_version.startswith("llm=") and ev.relevance == {"fed": 0.9}
    assert ev.cluster_id == cluster_before and ev.is_canonical is True
    assert ev.body_text is None
    assert len(bus.on(ALERTS)) == 1


@respx.mock
async def test_reenrich_keeps_lang_from_first_pass(bus, redis, config, http, prompt):
    respx.get("https://example.com/a1").respond(404)
    svc, _, _ = make(bus, redis, config, http, prompt, mock="not json")
    await svc.handle_raw(raw(summary=LONG_EN).model_dump(mode="json"))
    first_lang = bus.on(ENRICHED)[0].lang
    assert first_lang == "en"
    svc2, _, _ = make(bus, redis, config, http, prompt, mock=LLM_OK)
    assert await svc2.process_reenrich() == 1
    ev = bus.on(ENRICHED)[-1]
    assert ev.lang == "en" and ev.body_text is None


async def test_reenrich_accepts_legacy_bare_item(bus, redis, config, http, prompt):
    svc, _, _ = make(bus, redis, config, http, prompt)
    await redis.lpush(REENRICH_QUEUE, raw("old").model_dump_json())
    assert await svc.process_reenrich() == 1
    assert bus.on(ENRICHED)[0].lang is None


@respx.mock
async def test_body_text_capped_on_bus(bus, redis, config, http, prompt):
    respx.get("https://example.com/a1").respond(
        200,
        headers={"content-type": "text/html"},
        text="<html><body><article>"
        + "".join(f"<p>The FOMC paragraph number {i} says things. </p>" for i in range(2000))
        + "</article></body></html>",
    )
    svc, _, _ = make(bus, redis, config, http, prompt)
    await svc.handle_raw(raw().model_dump(mode="json"))
    (ev,) = bus.on(ENRICHED)
    assert ev.body_text is not None
    assert len(ev.body_text) == MAX_BODY_CHARS


async def test_reenrich_failure_requeues_and_stops(bus, redis, config, http, prompt):
    svc, llm, _ = make(bus, redis, config, http, prompt, mock="not json")
    for aid in ("q1", "q2"):
        await redis.lpush(REENRICH_QUEUE, raw(aid).model_dump_json())
    assert await svc.process_reenrich() == 0
    assert llm.calls == 1  # stopped at first failure
    assert await redis.llen(REENRICH_QUEUE) == 2
    # the failed item (q1, the oldest) is retried first
    assert RawArticle.model_validate_json(await redis.rpop(REENRICH_QUEUE)).article_id == "q1"


async def test_reenrich_missing_cluster_hash_uses_article_id(bus, redis, config, http, prompt):
    svc, _, _ = make(bus, redis, config, http, prompt)
    await redis.lpush(REENRICH_QUEUE, raw("zz").model_dump_json())
    await svc.process_reenrich()
    ev = bus.on(ENRICHED)[0]
    assert ev.cluster_id == "zz" and ev.is_canonical is False
    assert bus.on(ALERTS) == []


async def test_reenrich_respects_budget(bus, redis, config, http, prompt):
    svc, llm, budget = make(bus, redis, config, http, prompt, daily=1.0)
    await budget.add(1.0)
    await redis.lpush(REENRICH_QUEUE, raw("n1", title="oilprice", summary="").model_dump_json())
    assert await svc.process_reenrich() == 0
    assert llm.calls == 0
    assert await redis.llen(REENRICH_QUEUE) == 1


async def test_reenrich_drops_corrupt_item(bus, redis, config, http, prompt):
    svc, _, _ = make(bus, redis, config, http, prompt)
    await redis.lpush(REENRICH_QUEUE, "{garbage")
    assert await svc.process_reenrich() == 0
    assert await redis.llen(REENRICH_QUEUE) == 0


# ------------------------------------------------------------------ live registry (Task 10)


class Live:
    def __init__(self, cfg: TopicsConfig) -> None:
        self.cfg = cfg

    def __call__(self) -> TopicsConfig:
        return self.cfg


def make_live(bus, redis, live, http, prompt, *, owners=None, user_budgets=None, daily=10.0):
    budget = LlmBudget(redis, daily, clock=lambda: NOW)
    llm = Spy(LlmEnricher("openai/m1", None, prompt, budget, mock_response=LLM_OK))
    svc = EnricherService(
        bus,
        redis,
        live,
        http,
        ClusterIndex(redis),
        llm,
        budget,
        clock=lambda: NOW,
        owner_of=(owners or {}).get,
        user_budget_usd=(user_budgets or {}).get,
    )
    return svc, llm, budget


@respx.mock
async def test_enricher_uses_live_registry(bus, redis, config, http, prompt):
    respx.get(url__regex=r"https://example\.com/.*").respond(404)
    live = Live(config)
    svc, llm, _ = make_live(bus, redis, live, http, prompt)
    await svc.handle_raw(raw("a1").model_dump(mode="json"))
    assert llm.topics == [["fed"]]

    # The registry swaps its snapshot: the same text now matches a different topic.
    tenant = TenantConfig.model_validate({"id": "x", "alert_channels": []})
    live.cfg = TopicsConfig(tenants=[tenant], topics=[_topic("other", "fomc", threshold=0.5)])
    r2 = raw("a2", title="Fomc minutes show a split committee on balance sheet runoff")
    await svc.handle_raw(r2.model_dump(mode="json"))
    assert llm.topics[-1] == ["other"]
    alerts = bus.on(ALERTS)
    assert [a.topic_id for a in alerts] == ["fed", "other"]


@respx.mock
async def test_user_budget_exhausted_skips_llm(bus, redis, config, http, prompt):
    respx.get(url__regex=r"https://example\.com/.*").respond(404)
    svc, llm, _ = make_live(
        bus,
        redis,
        Live(config),
        http,
        prompt,
        owners={"fed": "u1", "other": "u2"},
        user_budgets={"u1": 5.0, "u2": 1.0},
    )
    await LlmBudget(redis, 1.0, clock=lambda: NOW, scope="u2").add(1.0)
    # "other" (normal, owner u2 exhausted) -> no call even though the global budget is fine.
    await svc.handle_raw(raw("n1", title="oilprice jumps").model_dump(mode="json"))
    assert llm.calls == 0
    assert await redis.llen(REENRICH_QUEUE) == 0
    # "fed" (owner u1 within budget) -> call.
    await svc.handle_raw(raw("n2").model_dump(mode="json"))
    assert llm.calls == 1


@respx.mock
async def test_cost_charged_to_global_and_owner_of_highest_priority(
    bus, redis, config, http, prompt, monkeypatch
):
    import litellm

    monkeypatch.setattr(litellm, "completion_cost", lambda **_: 0.25)
    respx.get(url__regex=r"https://example\.com/.*").respond(404)
    svc, llm, budget = make_live(
        bus,
        redis,
        Live(config),
        http,
        prompt,
        owners={"fed": "u1", "other": "u2"},
        user_budgets={"u1": 5.0, "u2": 5.0},
    )
    # Both topics are candidates; "fed" is high priority -> its owner pays.
    await svc.handle_raw(raw("c1", title="fomc and oilprice").model_dump(mode="json"))
    assert llm.topics == [["fed", "other"]]
    assert await budget.spent() == pytest.approx(0.25)
    assert await LlmBudget(redis, 5.0, clock=lambda: NOW, scope="u1").spent() == 0.25
    assert await LlmBudget(redis, 5.0, clock=lambda: NOW, scope="u2").spent() == 0.0


@respx.mock
async def test_unknown_owner_only_global_budget(bus, redis, config, http, prompt, monkeypatch):
    import litellm

    monkeypatch.setattr(litellm, "completion_cost", lambda **_: 0.1)
    respx.get(url__regex=r"https://example\.com/.*").respond(404)
    svc, llm, budget = make_live(bus, redis, Live(config), http, prompt)
    await svc.handle_raw(raw("o1").model_dump(mode="json"))
    assert llm.calls == 1
    assert await budget.spent() == pytest.approx(0.1)
    assert await redis.keys("llm_cost:*") == [f"llm_cost:{NOW:%Y-%m-%d}"]


def _two_normal_owners() -> TopicsConfig:
    tenant = TenantConfig.model_validate({"id": "x", "alert_channels": []})
    return TopicsConfig(
        tenants=[tenant], topics=[_topic("fed", "fomc"), _topic("other", "oilprice")]
    )


@respx.mock
async def test_exhausted_lead_owner_does_not_block_other_tenant(
    bus, redis, http, prompt, monkeypatch
):
    import litellm

    monkeypatch.setattr(litellm, "completion_cost", lambda **_: 0.25)
    respx.get(url__regex=r"https://example\.com/.*").respond(404)
    svc, llm, budget = make_live(
        bus,
        redis,
        Live(_two_normal_owners()),
        http,
        prompt,
        owners={"fed": "u1", "other": "u2"},
        user_budgets={"u1": 1.0, "u2": 5.0},
    )
    await LlmBudget(redis, 1.0, clock=lambda: NOW, scope="u1").add(1.0)
    await svc.handle_raw(raw("m1", title="fomc and oilprice").model_dump(mode="json"))
    assert llm.topics == [["other"]]  # u1's topic dropped, u2's still enriched
    (ev,) = bus.on(ENRICHED)
    assert ev.relevance == {"other": 0.9}
    assert await LlmBudget(redis, 5.0, clock=lambda: NOW, scope="u2").spent() == 0.25
    assert await LlmBudget(redis, 1.0, clock=lambda: NOW, scope="u1").spent() == 1.0
    assert await budget.spent() == pytest.approx(0.25)
    assert await redis.llen(REENRICH_QUEUE) == 0  # phase-1: budget-skipped is not queued


async def test_reenrich_user_exhausted_item_does_not_block_queue(bus, redis, http, prompt):
    svc, llm, _ = make_live(
        bus,
        redis,
        Live(_two_normal_owners()),
        http,
        prompt,
        owners={"fed": "u1", "other": "u2"},
        user_budgets={"u1": 1.0, "u2": 5.0},
    )
    await LlmBudget(redis, 1.0, clock=lambda: NOW, scope="u1").add(1.0)
    # rpop serves the oldest first: q1 (owner u1, exhausted), then q2 (owner u2).
    await redis.lpush(REENRICH_QUEUE, raw("q1", title="fomc news").model_dump_json())
    await redis.lpush(REENRICH_QUEUE, raw("q2", title="oilprice news").model_dump_json())
    assert await svc.process_reenrich(max_items=2) == 1
    assert llm.topics == [["other"]]
    assert [e.raw.article_id for e in bus.on(ENRICHED)] == ["q2"]
    assert await redis.llen(REENRICH_QUEUE) == 1
    left = RawArticle.model_validate_json(await redis.rpop(REENRICH_QUEUE))
    assert left.article_id == "q1"


async def test_reenrich_global_exhaustion_still_stops(bus, redis, http, prompt):
    svc, llm, budget = make_live(
        bus,
        redis,
        Live(_two_normal_owners()),
        http,
        prompt,
        owners={"fed": "u1", "other": "u2"},
        user_budgets={"u1": 5.0, "u2": 5.0},
        daily=1.0,
    )
    await budget.add(1.0)
    await redis.lpush(REENRICH_QUEUE, raw("g1", title="fomc news").model_dump_json())
    await redis.lpush(REENRICH_QUEUE, raw("g2", title="oilprice news").model_dump_json())
    assert await svc.process_reenrich() == 0
    assert llm.calls == 0
    assert RawArticle.model_validate_json(await redis.rpop(REENRICH_QUEUE)).article_id == "g1"
