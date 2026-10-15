"""Topic profile, source catalog entry and report schedule contracts (Topic Manager)."""

from __future__ import annotations

import itertools
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from apscheduler.triggers.cron import CronTrigger
from pydantic import BaseModel, ConfigDict, Field, HttpUrl, field_validator, model_validator

MIN_REPORT_PERIOD_S = 900  # 15m
MAX_REPORT_PERIOD_S = 7 * 86400  # 7d
FETCH_EVERY_MIN_S = 900
FETCH_EVERY_MAX_S = 3600
CRON_SAMPLE = 5  # gaps averaged to estimate a cron period

_INTERVAL_RE = re.compile(r"([0-9]+)(m|h|d)")
_UNIT_S = {"m": 60, "h": 3600, "d": 86400}


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


# --------------------------------------------------------------------------- schedules


class ReportSchedule(_Model):
    kind: Literal["interval", "cron"]
    period_s: int | None = None
    cron: str | None = None

    @model_validator(mode="after")
    def _consistent(self) -> ReportSchedule:
        if self.kind == "interval":
            if self.period_s is None or self.cron is not None:
                raise ValueError("interval schedule needs period_s and no cron")
            if not MIN_REPORT_PERIOD_S <= self.period_s <= MAX_REPORT_PERIOD_S:
                raise ValueError("report period must be between 15m and 7d")
        else:
            if not self.cron or self.period_s is not None:
                raise ValueError("cron schedule needs cron and no period_s")
        return self


def _zone(tz: str) -> ZoneInfo:
    try:
        return ZoneInfo(tz)
    except (ZoneInfoNotFoundError, ValueError, OSError) as exc:
        raise ValueError(f"unknown timezone {tz!r}") from exc


def _cron_trigger(expr: str, tz: str) -> CronTrigger:
    return CronTrigger.from_crontab(expr, timezone=_zone(tz))


def parse_report_every(value: str) -> ReportSchedule:
    """Parse '15m'..'7d' or 'cron:<5 fields>'. Raises ValueError otherwise."""
    if value.startswith("cron:"):
        expr = value[len("cron:") :].strip()
        if len(expr.split()) != 5:
            raise ValueError(f"invalid cron expression {expr!r}: expected 5 fields")
        try:
            _cron_trigger(expr, "UTC")
        except ValueError as exc:
            raise ValueError(f"invalid cron expression {expr!r}: {exc}") from exc
        return ReportSchedule(kind="cron", cron=expr)
    m = _INTERVAL_RE.fullmatch(value)
    if not m:
        raise ValueError(f"invalid report_every {value!r}: expected <n>m|h|d or cron:<expr>")
    period = int(m.group(1)) * _UNIT_S[m.group(2)]
    if not MIN_REPORT_PERIOD_S <= period <= MAX_REPORT_PERIOD_S:
        raise ValueError(f"report_every {value!r} out of range (15m..7d)")
    return ReportSchedule(kind="interval", period_s=period)


def _utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("naive datetime not allowed: timezone-aware required")
    return dt.astimezone(UTC)


def report_period_s(s: ReportSchedule, tz: str, now: datetime) -> int:
    """Seconds between reports; for cron, mean gap over the next occurrences."""
    _zone(tz)
    if s.kind == "interval":
        assert s.period_s is not None
        return s.period_s
    fires = [next_report_after(s, tz, now)]
    for _ in range(CRON_SAMPLE):
        fires.append(next_report_after(s, tz, fires[-1]))
    gaps = [(b - a).total_seconds() for a, b in itertools.pairwise(fires)]
    return round(sum(gaps) / len(gaps))


def fetch_every_s(s: ReportSchedule, tz: str, now: datetime) -> int:
    """clamp(report_period_s / 4, 900, 3600)."""
    quarter = report_period_s(s, tz, now) // 4
    return max(FETCH_EVERY_MIN_S, min(FETCH_EVERY_MAX_S, quarter))


def next_report_after(s: ReportSchedule, tz: str, after: datetime) -> datetime:
    """Next report instant strictly after `after`, as UTC-aware datetime."""
    after = _utc(after)
    _zone(tz)
    if s.kind == "interval":
        assert s.period_s is not None
        return after + timedelta(seconds=s.period_s)
    assert s.cron is not None
    trigger = _cron_trigger(s.cron, tz)
    local = after.astimezone(_zone(tz))
    nxt = trigger.get_next_fire_time(None, local)
    while nxt is not None and nxt.astimezone(UTC) <= after:
        nxt = trigger.get_next_fire_time(nxt, nxt)
    if nxt is None:
        raise ValueError(f"cron {s.cron!r} has no future fire time")
    return nxt.astimezone(UTC)


# --------------------------------------------------------------------------- profile

MAX_QUERIES_PER_LANG = 8
MIN_QUERIES_PER_LANG = 3


MAX_ENTITIES = 10
MAX_DESCRIPTION = 500  # every topic's description enters shared enrichment prompts (spec 7.4)


class TopicProfile(_Model):
    description: str = Field(max_length=MAX_DESCRIPTION)
    languages: list[Literal["it", "en"]] = Field(min_length=1, max_length=2)
    queries: dict[str, list[str]]
    keywords_must_any: list[Annotated[str, Field(min_length=3)]] = Field(
        min_length=5, max_length=20
    )
    entities: list[str] = Field(default_factory=list)
    domains: list[str] = Field(default_factory=list)
    source_ids: list[str] = Field(default_factory=list, max_length=15)
    proposed_feeds: list[HttpUrl] = Field(default_factory=list, max_length=5)
    search_providers: list[Literal["google_news", "gdelt", "finnhub", "scholar_query"]] = Field(
        default_factory=list
    )
    trusted_domains: list[str] = Field(default_factory=list)

    @field_validator("entities")
    @classmethod
    def _entities(cls, values: list[str]) -> list[str]:
        out: list[str] = []
        seen: set[str] = set()
        for raw in values:
            v = raw.strip()
            if not v or v.lower() in seen:
                continue
            if len(v) > 80:
                raise ValueError(f"entity {v[:20]!r}... exceeds 80 characters")
            seen.add(v.lower())
            out.append(v)
        if len(out) > MAX_ENTITIES:
            raise ValueError(f"at most {MAX_ENTITIES} entities allowed")
        return out

    @model_validator(mode="after")
    def _queries(self) -> TopicProfile:
        if len(set(self.languages)) != len(self.languages):
            raise ValueError("duplicate languages")
        if set(self.queries) != set(self.languages):
            raise ValueError("queries keys must match languages")
        for lang, qs in self.queries.items():
            if not MIN_QUERIES_PER_LANG <= len(qs) <= MAX_QUERIES_PER_LANG:
                raise ValueError(f"queries[{lang!r}] must have 3-8 entries")
            for q in qs:
                if not 2 <= len(q) <= 80:
                    raise ValueError(f"query {q!r} must be 2-80 characters")
        return self


# --------------------------------------------------------------------------- source catalog


class SourceSpec(_Model):
    id: str
    name: str
    domain: str
    family: Literal["institution", "research", "press", "filing"]
    authority: Literal["official", "research", "press", "aggregator"]
    access: Literal["api", "rss", "sitemap", "scrape"]
    provider: str
    config: dict[str, Any] = Field(default_factory=dict)
    languages: list[str] = Field(default_factory=list)
    tags: list[str] = Field(default_factory=list)
    min_interval_s: int = Field(ge=60)
    status: Literal["active", "degraded", "disabled"] = "active"
    verified: str | None = None


def load_sources_seed(path: str | Path) -> list[SourceSpec]:
    """Load and validate a source catalog seed file (YAML list of SourceSpec).

    Raises ValueError on a non-list document, a malformed entry or duplicate ids.
    """
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, list):
        raise ValueError(f"{path}: expected a YAML list of sources")  # noqa: TRY004
    specs = [SourceSpec.model_validate(item) for item in data]
    seen: set[str] = set()
    for spec in specs:
        if spec.id in seen:
            raise ValueError(f"{path}: duplicate source id {spec.id!r}")
        seen.add(spec.id)
    return specs
