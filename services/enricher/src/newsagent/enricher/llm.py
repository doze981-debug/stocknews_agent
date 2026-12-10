"""LLM enrichment (entities, per-topic relevance, sentiment) via litellm."""

import contextlib
import json
from collections.abc import Iterator
from contextvars import ContextVar
from pathlib import Path
from typing import get_args

import litellm
import structlog
from newsagent.common.budget import LlmBudget
from newsagent.common.prompt import prompt_safe
from newsagent.contracts.config import TopicConfig
from newsagent.contracts.events import Entity
from pydantic import BaseModel

TEMPERATURE = 0
TIMEOUT_S = 30
_ENTITY_TYPES = set(get_args(Entity.model_fields["type"].annotation))

log = structlog.get_logger(__name__)

# Extra budgets (e.g. the topic owner's, spec 6.5) charged on top of the enricher's global one
# for the calls made inside `charging(...)`.
_extra_budgets: ContextVar[tuple[LlmBudget, ...]] = ContextVar(
    "enricher_llm_extra_budgets", default=()
)


@contextlib.contextmanager
def charging(*budgets: LlmBudget) -> Iterator[None]:
    token = _extra_budgets.set(tuple(budgets))
    try:
        yield
    finally:
        _extra_budgets.reset(token)


class LlmResult(BaseModel):
    entities: list[Entity]
    relevance: dict[str, float]
    sentiment: float | None
    model: str


def _num(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return float(value)


def _clamp(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


def _parse_json(content: str) -> dict:
    text = content.strip()
    if text.startswith("```"):
        text = text.split("\n", 1)[1] if "\n" in text else ""
        text = text.rsplit("```", 1)[0]
    data = json.loads(text.strip())
    if not isinstance(data, dict):
        raise TypeError("LLM output is not a JSON object")
    return data


MOCK_WILDCARD = "*"


def _sanitize(data: dict, topic_ids: set[str], model: str, *, wildcard: bool = False) -> LlmResult:
    """Validate and clamp the LLM output. With `wildcard` (LLM_MOCK_RESPONSE only: e2e and the
    live demo, whose topic ids are generated at creation) a relevance key "*" applies to every
    candidate topic without an explicit score; real LLM output never gets this."""
    entities: list[Entity] = []
    raw_entities = data.get("entities")
    for item in raw_entities if isinstance(raw_entities, list) else []:
        if not isinstance(item, dict):
            continue
        value = item.get("value")
        conf = _num(item.get("confidence"))
        if not isinstance(value, str) or not value.strip() or conf is None:
            continue
        etype = item.get("type")
        if etype not in _ENTITY_TYPES:
            etype = "other"
        entities.append(Entity(type=etype, value=value.strip(), confidence=_clamp(conf, 0.0, 1.0)))
    relevance: dict[str, float] = {}
    raw_rel = data.get("relevance")
    for tid, val in raw_rel.items() if isinstance(raw_rel, dict) else []:
        v = _num(val)
        if tid in topic_ids and v is not None:
            relevance[tid] = _clamp(v, 0.0, 1.0)
    star = _num(raw_rel.get(MOCK_WILDCARD)) if wildcard and isinstance(raw_rel, dict) else None
    if star is not None:
        for tid in topic_ids - relevance.keys():
            relevance[tid] = _clamp(star, 0.0, 1.0)
    sent = _num(data.get("sentiment"))
    sentiment = None if sent is None else _clamp(sent, -1.0, 1.0)
    return LlmResult(entities=entities, relevance=relevance, sentiment=sentiment, model=model)


class LlmEnricher:
    def __init__(
        self,
        model: str,
        fallback: str | None,
        prompt_path: Path,
        budget: LlmBudget,
        mock_response: str | None = None,
        api_base: str | None = None,
    ) -> None:
        self._model = model
        self._fallback = fallback
        self._budget = budget
        self._mock = mock_response
        self._api_base = api_base
        self.prompt_id = prompt_path.stem
        self._prompt_path = prompt_path
        self._prompts: dict[Path, str] = {}
        self._load(prompt_path)

    def _load(self, path: Path) -> str:
        if path not in self._prompts:
            self._prompts[path] = path.read_text(encoding="utf-8")
        return self._prompts[path]

    async def _complete(self, model: str, prompt: str, *, json_mode: bool) -> str:
        kwargs: dict = {
            "messages": [{"role": "user", "content": prompt}],
            "temperature": TEMPERATURE,
            "timeout": TIMEOUT_S,
        }
        if json_mode:
            kwargs["response_format"] = {"type": "json_object"}
        if self._mock is not None:
            kwargs["mock_response"] = self._mock
        if self._api_base:
            kwargs["api_base"] = self._api_base
        resp = await litellm.acompletion(model, **kwargs)
        try:
            cost = float(litellm.completion_cost(completion_response=resp))
        except Exception:  # noqa: BLE001 - unknown/mock models have no price
            cost = 0.0
        await self._budget.add(cost)
        for budget in _extra_budgets.get():
            try:
                await budget.add(cost)
            except Exception:  # accounting must not lose the completion
                log.exception("llm_cost_accounting_failed", scope=budget.scope)
        content = resp.choices[0].message.content
        if not isinstance(content, str):
            raise TypeError("empty LLM response")
        return content

    def _models(self) -> list[str]:
        return [self._model] + ([self._fallback] if self._fallback else [])

    async def enrich(self, title: str, text: str, topics: list[TopicConfig]) -> LlmResult | None:
        # Every value is DATA inside a delimited block (<topics>, <article>): angle brackets are
        # neutralised so no value can close its block, and a description is folded to one line
        # so it cannot forge another "id: description" entry (spec 7.4).
        prompt = self._load(self._prompt_path).format_map(
            {
                "title": prompt_safe(" ".join(title.split())),
                "text": prompt_safe(text),
                "topics": "\n".join(
                    f"{prompt_safe(t.id)}: {prompt_safe(' '.join(t.description.split()))}"
                    for t in topics
                ),
            }
        )
        topic_ids = {t.id for t in topics}
        for model in self._models():
            try:
                content = await self._complete(model, prompt, json_mode=True)
                return _sanitize(
                    _parse_json(content), topic_ids, model, wildcard=self._mock is not None
                )
            except Exception as exc:  # noqa: BLE001 - any failure triggers the fallback
                log.warning("llm_failed", model=model, error=repr(exc))
        return None

    async def summarize(self, prompt_path: Path, variables: dict[str, str]) -> str | None:
        """Free-text completion with the same fallback/budget path (caller checks budget)."""
        prompt = self._load(prompt_path).format_map(variables)
        for model in self._models():
            try:
                return (await self._complete(model, prompt, json_mode=False)).strip()
            except Exception as exc:  # noqa: BLE001
                log.warning("llm_failed", model=model, error=repr(exc))
        return None
