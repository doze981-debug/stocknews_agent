"""Daily LLM spend tracking (UTC day) with an 80% warning and a 100% gate.

Without `scope` the budget is the global one (`llm_cost:{date}`); with a scope (e.g. a user
id) it is a separate per-scope budget (`llm_cost:{scope}:{date}`). Callers that must honour
both (spec 6.5) hold one instance of each.
"""

from collections.abc import Callable
from datetime import datetime

import structlog
from newsagent.common.metrics import LLM_COST_USD_TODAY
from newsagent.common.settings import utcnow

TTL_S = 3 * 24 * 3600
WARN_RATIO = 0.8
GLOBAL_LABEL = "all"  # metric label of the global (unscoped) budget

log = structlog.get_logger(__name__)


class LlmBudget:
    def __init__(
        self,
        redis,
        daily_usd: float,
        clock: Callable[[], datetime] = utcnow,
        *,
        scope: str | None = None,
    ) -> None:
        if scope is not None and (not scope or ":" in scope):
            raise ValueError(f"invalid budget scope {scope!r}")
        self._r = redis
        self._daily = daily_usd
        self._clock = clock
        self._scope = scope
        self._prefix = "" if scope is None else f"{scope}:"

    @property
    def scope(self) -> str | None:
        return self._scope

    @property
    def daily_usd(self) -> float:
        return self._daily

    def _date(self) -> str:
        return self._clock().strftime("%Y-%m-%d")

    async def spent(self) -> float:
        return float(await self._r.get(f"llm_cost:{self._prefix}{self._date()}") or 0.0)

    async def add(self, usd: float) -> None:
        date = self._date()
        key = f"llm_cost:{self._prefix}{date}"
        total = float(await self._r.incrbyfloat(key, usd))
        await self._r.expire(key, TTL_S)
        LLM_COST_USD_TODAY.labels(self._scope or GLOBAL_LABEL).set(total)
        if total >= WARN_RATIO * self._daily:
            first = await self._r.set(f"llm_warn:{self._prefix}{date}", "1", nx=True, ex=TTL_S)
            if first:
                log.warning(
                    "budget_warning",
                    spent_usd=total,
                    daily_usd=self._daily,
                    date=date,
                    scope=self._scope or GLOBAL_LABEL,
                )

    async def allows(self, priority: str) -> bool:
        if await self.spent() < self._daily:
            return True
        return priority == "high"
