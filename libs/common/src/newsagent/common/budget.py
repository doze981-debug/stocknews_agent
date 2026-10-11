"""Daily LLM spend tracking (UTC day) with an 80% warning and a 100% gate."""

from collections.abc import Callable
from datetime import datetime

import structlog
from newsagent.common.metrics import LLM_COST_USD_TODAY
from newsagent.common.settings import utcnow

TTL_S = 3 * 24 * 3600
WARN_RATIO = 0.8

log = structlog.get_logger(__name__)


class LlmBudget:
    def __init__(self, redis, daily_usd: float, clock: Callable[[], datetime] = utcnow) -> None:
        self._r = redis
        self._daily = daily_usd
        self._clock = clock

    def _date(self) -> str:
        return self._clock().strftime("%Y-%m-%d")

    async def spent(self) -> float:
        return float(await self._r.get(f"llm_cost:{self._date()}") or 0.0)

    async def add(self, usd: float) -> None:
        date = self._date()
        key = f"llm_cost:{date}"
        total = float(await self._r.incrbyfloat(key, usd))
        await self._r.expire(key, TTL_S)
        LLM_COST_USD_TODAY.set(total)
        if total >= WARN_RATIO * self._daily:
            first = await self._r.set(f"llm_warn:{date}", "1", nx=True, ex=TTL_S)
            if first:
                log.warning("budget_warning", spent_usd=total, daily_usd=self._daily, date=date)

    async def allows(self, priority: str) -> bool:
        if await self.spent() < self._daily:
            return True
        return priority == "high"
