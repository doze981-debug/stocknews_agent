"""LiteLLM-backed `llm_call(prompt) -> str | None` for the profiler (wired in __main__).

Cost attribution: the profiler declares, around each call, which budgets pay for it
(`charging(global, user)`); the call adds the completion cost to each of them (spec 6.5).
"""

import contextlib
from collections.abc import Awaitable, Callable, Iterator
from contextvars import ContextVar

import litellm
import structlog
from newsagent.common.budget import LlmBudget

TEMPERATURE = 0
TIMEOUT_S = 30
DEFAULT_UNPRICED_COST_USD = 0.002  # Settings.llm_est_cost_per_call_usd default

LlmCall = Callable[[str], Awaitable[str | None]]

_charged: ContextVar[tuple[LlmBudget, ...]] = ContextVar("profiler_llm_budgets", default=())

log = structlog.get_logger(__name__)


@contextlib.contextmanager
def charging(*budgets: LlmBudget) -> Iterator[None]:
    token = _charged.set(tuple(budgets))
    try:
        yield
    finally:
        _charged.reset(token)


async def _charge(cost: float) -> None:
    for budget in _charged.get():
        try:
            await budget.add(cost)
        except Exception:  # accounting must not lose the completion
            log.exception("llm_cost_accounting_failed", scope=budget.scope)


def make_llm_call(
    model: str,
    fallback: str | None,
    mock_response: str | None = None,
    *,
    unpriced_cost_usd: float = DEFAULT_UNPRICED_COST_USD,
    api_base: str | None = None,
) -> LlmCall:
    """JSON-mode completion at temperature 0 with a fallback model; None if both fail.

    When LiteLLM cannot price a completion (unknown model), `unpriced_cost_usd`
    (LLM_EST_COST_PER_CALL_USD) is charged so the budgets still advance.
    """
    models = [model] + ([fallback] if fallback else [])

    async def call(prompt: str) -> str | None:
        for m in models:
            kwargs: dict = {
                "messages": [{"role": "user", "content": prompt}],
                "temperature": TEMPERATURE,
                "timeout": TIMEOUT_S,
                "response_format": {"type": "json_object"},
            }
            if mock_response is not None:
                kwargs["mock_response"] = mock_response
            if api_base:
                kwargs["api_base"] = api_base
            try:
                resp = await litellm.acompletion(m, **kwargs)
                try:
                    cost = float(litellm.completion_cost(completion_response=resp))
                except Exception:  # noqa: BLE001 - unknown/mock models have no price
                    cost = unpriced_cost_usd
                await _charge(cost)
                content = resp.choices[0].message.content
                if not isinstance(content, str) or not content.strip():
                    raise TypeError("empty LLM response")
                return content
            except Exception as exc:  # noqa: BLE001 - any failure triggers the fallback
                log.warning("profiler_llm_failed", model=m, error=repr(exc))
        return None

    return call
