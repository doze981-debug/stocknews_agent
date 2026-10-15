"""Topic-agnostic configuration: topics are data, services hold no domain logic."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Literal
from zoneinfo import ZoneInfo

import yaml
from apscheduler.triggers.cron import CronTrigger
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_CHANNEL_RE = re.compile(r"^(telegram|email):[A-Za-z0-9_-]+$")

TOPIC_DEFAULTS: dict[str, Any] = {
    "languages": ["en"],
    "schedule": "*/15 * * * *",
    "alert_threshold": 0.85,
    "alerts_per_hour": 5,
    "digest_min_relevance": 0.5,
}


_TOP_LEVEL_KEYS = {"defaults", "tenants", "topics", "provider_limits"}


def _check_cron(value: str) -> str:
    try:
        CronTrigger.from_crontab(value)
    except ValueError as exc:
        raise ValueError(f"invalid cron expression {value!r}: {exc}") from exc
    return value


def _check_channels(values: list[str]) -> list[str]:
    for v in values:
        if not _CHANNEL_RE.match(v):
            raise ValueError(f"invalid channel {v!r}: expected 'telegram:<name>' or 'email:<name>'")
    return values


class DigestConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cron: str
    tz: str
    channels: list[str]

    @field_validator("cron")
    @classmethod
    def _cron(cls, v: str) -> str:
        return _check_cron(v)

    @field_validator("tz")
    @classmethod
    def _tz(cls, v: str) -> str:
        try:
            ZoneInfo(v)
        except Exception as exc:
            raise ValueError(f"unknown timezone {v!r}") from exc
        return v

    @field_validator("channels")
    @classmethod
    def _channels(cls, v: list[str]) -> list[str]:
        return _check_channels(v)


class TenantConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    alert_channels: list[str] = Field(default_factory=list)
    digest: DigestConfig | None = None

    @field_validator("alert_channels")
    @classmethod
    def _channels(cls, v: list[str]) -> list[str]:
        return _check_channels(v)


class ProviderLimit(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rate_per_minute: float = Field(gt=0)
    burst: int = Field(ge=1)


DEFAULT_PROVIDER_LIMITS: dict[str, ProviderLimit] = {
    "rss": ProviderLimit(rate_per_minute=120, burst=10),
    "gdelt": ProviderLimit(rate_per_minute=12, burst=1),
    "finnhub": ProviderLimit(rate_per_minute=50, burst=5),
}


class TopicConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    tenant: str
    description: str
    priority: Literal["high", "normal"] = "normal"
    queries: list[str]
    keywords_must_any: list[str] = Field(default_factory=list)
    entities: list[str] = Field(default_factory=list)
    trusted_domains: list[str] = Field(default_factory=list)
    languages: list[str]
    schedule: str = "*/15 * * * *"
    alert_threshold: float = Field(ge=0, le=1)
    alerts_per_hour: int = Field(ge=1)
    digest_min_relevance: float = Field(ge=0, le=1)
    providers: dict[str, dict] = Field(default_factory=dict)

    @field_validator("schedule")
    @classmethod
    def _cron(cls, v: str) -> str:
        return _check_cron(v)


class TopicsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tenants: list[TenantConfig]
    topics: list[TopicConfig]
    provider_limits: dict[str, ProviderLimit] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _cross_checks(self) -> TopicsConfig:
        tenant_ids = [t.id for t in self.tenants]
        if len(set(tenant_ids)) != len(tenant_ids):
            raise ValueError("duplicate tenant id")
        seen: set[str] = set()
        for t in self.topics:
            if t.id in seen:
                raise ValueError(f"duplicate topic id {t.id!r}")
            seen.add(t.id)
            if t.tenant not in tenant_ids:
                raise ValueError(f"topic {t.id!r} references unknown tenant {t.tenant!r}")
        return self

    def topic(self, topic_id: str) -> TopicConfig:
        for t in self.topics:
            if t.id == topic_id:
                return t
        raise KeyError(topic_id)

    def tenant(self, tenant_id: str) -> TenantConfig:
        for t in self.tenants:
            if t.id == tenant_id:
                return t
        raise KeyError(tenant_id)

    def topics_for_tenant(self, tenant_id: str) -> list[TopicConfig]:
        return [t for t in self.topics if t.tenant == tenant_id]


def load_provider_limits(path: Path) -> dict[str, ProviderLimit]:
    """Provider rate limits: phase-1 defaults overridden by the `provider_limits` section of
    the topics file when it exists (DB-driven services have no other source for them)."""
    limits = {k: v.model_copy() for k, v in DEFAULT_PROVIDER_LIMITS.items()}
    p = Path(path)
    if not p.is_file():
        return limits
    raw = yaml.safe_load(p.read_text()) or {}
    if not isinstance(raw, dict):
        raise TypeError(f"topics file {p} is not a mapping")
    for name, lim in (raw.get("provider_limits") or {}).items():
        limits[name] = ProviderLimit.model_validate(lim)
    return limits


def load_topics(path: Path, known_providers: set[str] | None = None) -> TopicsConfig:
    """Load and validate a topics file; `defaults` are merged into each topic (topic wins)."""
    raw = yaml.safe_load(Path(path).read_text()) or {}
    unknown_top = set(raw) - _TOP_LEVEL_KEYS
    if unknown_top:
        raise ValueError(f"unknown top-level keys in topics file: {', '.join(sorted(unknown_top))}")
    defaults = {**TOPIC_DEFAULTS, **(raw.get("defaults") or {})}
    topics = [{**defaults, **t} for t in raw.get("topics") or []]
    limits = {k: v.model_copy() for k, v in DEFAULT_PROVIDER_LIMITS.items()}
    for name, lim in (raw.get("provider_limits") or {}).items():
        limits[name] = ProviderLimit.model_validate(lim)
    cfg = TopicsConfig.model_validate(
        {"tenants": raw.get("tenants") or [], "topics": topics, "provider_limits": limits}
    )
    if known_providers is not None:
        for t in cfg.topics:
            unknown = set(t.providers) - known_providers
            if unknown:
                raise ValueError(
                    f"topic {t.id!r} uses unregistered providers: {', '.join(sorted(unknown))}"
                )
    return cfg
