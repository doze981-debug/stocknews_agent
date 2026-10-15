import json
from pathlib import Path
from types import SimpleNamespace

import fakeredis
import litellm
import pytest
from newsagent.common.budget import LlmBudget
from newsagent.contracts.config import TopicConfig
from newsagent.enricher.llm import LlmEnricher


def _topic(tid: str, desc: str = "d") -> TopicConfig:
    return TopicConfig(
        id=tid,
        tenant="x",
        description=desc,
        queries=["q"],
        languages=["en"],
        schedule="*/15 * * * *",
        alert_threshold=0.8,
        alerts_per_hour=3,
        digest_min_relevance=0.5,
    )


@pytest.fixture
async def redis():
    r = fakeredis.FakeAsyncRedis(decode_responses=True)
    yield r
    await r.aclose()


@pytest.fixture
def prompt(tmp_path: Path) -> Path:
    p = tmp_path / "enrich_v1.md"
    p.write_text('T: {title}\nX: {text}\nTOPICS:\n{topics}\nJSON {{"a": 1}}\n')
    return p


VALID = (
    '{"entities":[{"type":"ticker","value":"SPY","confidence":0.9}],'
    '"relevance":{"fed-rates":0.9},"sentiment":-0.2}'
)


def _llm(redis, prompt, mock=VALID, fallback=None, model="openai/m1") -> LlmEnricher:
    return LlmEnricher(model, fallback, prompt, LlmBudget(redis, 10.0), mock_response=mock)


async def test_llm_valid_json(redis, prompt):
    llm = _llm(redis, prompt)
    res = await llm.enrich("t", "text", [_topic("fed-rates")])
    assert res is not None
    assert res.model == "openai/m1"
    assert res.entities[0].value == "SPY"
    assert res.relevance == {"fed-rates": 0.9}
    assert res.sentiment == -0.2
    assert llm.prompt_id == "enrich_v1"


async def test_llm_fenced_json(redis, prompt):
    llm = _llm(redis, prompt, mock="```json\n" + VALID + "\n```")
    res = await llm.enrich("t", "x", [_topic("fed-rates")])
    assert res is not None and res.relevance == {"fed-rates": 0.9}


async def test_llm_sanitizes(redis, prompt):
    mock = json.dumps(
        {
            "entities": [{"type": "company", "value": "ACME", "confidence": 3}],
            "relevance": {"fed-rates": 1.7, "altro": 0.5},
            "sentiment": "negative",
        }
    )
    res = await _llm(redis, prompt, mock=mock).enrich("t", "x", [_topic("fed-rates")])
    assert res is not None
    assert res.relevance == {"fed-rates": 1.0}
    assert res.sentiment is None
    assert res.entities[0].type == "other"
    assert res.entities[0].confidence == 1.0


async def test_llm_sanitize_bad_shapes_never_raise(redis, prompt):
    mock = json.dumps({"entities": "x", "relevance": {"fed-rates": "hi"}, "sentiment": 5})
    res = await _llm(redis, prompt, mock=mock).enrich("t", "x", [_topic("fed-rates")])
    assert res is not None
    assert res.entities == [] and res.relevance == {} and res.sentiment == 1.0


async def test_llm_invalid_json_uses_fallback(redis, prompt, monkeypatch):
    async def fake(model, **kw):
        content = "not json" if model == "openai/m1" else VALID
        return litellm.ModelResponse(
            choices=[{"message": {"role": "assistant", "content": content}}], model=model
        )

    monkeypatch.setattr(litellm, "acompletion", fake)
    llm = LlmEnricher("openai/m1", "openai/m2", prompt, LlmBudget(redis, 10.0))
    res = await llm.enrich("t", "x", [_topic("fed-rates")])
    assert res is not None and res.model == "openai/m2"


async def test_llm_exception_uses_fallback(redis, prompt, monkeypatch):
    async def fake(model, **kw):
        if model == "openai/m1":
            raise RuntimeError("boom")
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=VALID))])

    monkeypatch.setattr(litellm, "acompletion", fake)
    llm = LlmEnricher("openai/m1", "openai/m2", prompt, LlmBudget(redis, 10.0))
    res = await llm.enrich("t", "x", [_topic("fed-rates")])
    assert res is not None and res.model == "openai/m2"


async def test_llm_both_fail_returns_none(redis, prompt):
    llm = _llm(redis, prompt, mock="not json", fallback="openai/m2")
    assert await llm.enrich("t", "x", [_topic("fed-rates")]) is None


async def test_llm_no_fallback_fails_none(redis, prompt):
    assert await _llm(redis, prompt, mock="nope").enrich("t", "x", [_topic("a")]) is None


async def test_llm_call_args_and_cost_charged(redis, prompt, monkeypatch):
    seen = {}

    async def fake(model, **kw):
        seen.update(kw, model=model)
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=VALID))])

    monkeypatch.setattr(litellm, "acompletion", fake)
    monkeypatch.setattr(litellm, "completion_cost", lambda completion_response: 0.25)
    budget = LlmBudget(redis, 10.0)
    llm = LlmEnricher("openai/m1", None, prompt, budget)
    await llm.enrich("Title", "Body", [_topic("fed-rates", "Fed policy")])
    assert seen["temperature"] == 0 and seen["timeout"] == 30
    assert seen["response_format"] == {"type": "json_object"}
    assert "mock_response" not in seen
    content = seen["messages"][0]["content"]
    assert "T: Title" in content and "fed-rates: Fed policy" in content
    assert '{"a": 1}' in content
    assert await budget.spent() == pytest.approx(0.25)


async def test_summarize_returns_text_and_charges_budget(redis, tmp_path, monkeypatch):
    p = tmp_path / "digest_v1.md"
    p.write_text("Summarize {topic}")

    async def fake(model, **kw):
        assert kw["messages"][0]["content"] == "Summarize fed"
        return SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content="  hello \n"))]
        )

    monkeypatch.setattr(litellm, "acompletion", fake)
    monkeypatch.setattr(litellm, "completion_cost", lambda completion_response: 0.1)
    budget = LlmBudget(redis, 10.0)
    llm = LlmEnricher("openai/m1", None, p, budget)
    assert await llm.summarize(p, {"topic": "fed"}) == "hello"
    assert await budget.spent() == pytest.approx(0.1)


async def test_summarize_failure_returns_none(redis, tmp_path, monkeypatch):
    p = tmp_path / "d.md"
    p.write_text("x")

    async def fake(model, **kw):
        raise RuntimeError("down")

    monkeypatch.setattr(litellm, "acompletion", fake)
    llm = LlmEnricher("openai/m1", "openai/m2", p, LlmBudget(redis, 10.0))
    assert await llm.summarize(p, {}) is None


async def test_mock_wildcard_relevance_applies_to_every_candidate(redis, prompt):
    # E2E/live demo: topic ids are generated at creation, so the fixed mock uses "*".
    mock = json.dumps({"entities": [], "relevance": {"*": 0.95, "b": 0.3}, "sentiment": 0})
    res = await _llm(redis, prompt, mock=mock).enrich("t", "x", [_topic("a"), _topic("b")])
    assert res is not None
    assert res.relevance == {"a": 0.95, "b": 0.3}


async def test_wildcard_ignored_for_real_llm_output(redis, prompt, monkeypatch):
    content = json.dumps({"entities": [], "relevance": {"*": 0.95}, "sentiment": 0})

    async def fake(model, **kw):
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=content))])

    monkeypatch.setattr(litellm, "acompletion", fake)
    llm = LlmEnricher("openai/m1", None, prompt, LlmBudget(redis, 10.0))
    res = await llm.enrich("t", "x", [_topic("a")])
    assert res is not None and res.relevance == {}
