from typing import ClassVar, Protocol

import httpx
from newsagent.contracts.config import TopicConfig
from newsagent.contracts.events import UtcDatetime
from pydantic import BaseModel


class ProviderItem(BaseModel):
    url: str
    title: str
    summary: str | None = None
    published_at: UtcDatetime | None = None
    payload: dict = {}


class ProviderError(Exception):
    """A provider fetch failed (after retries, or non-retryable)."""


class Disallowed(ProviderError):
    """The site's robots.txt forbids the fetch. Not a fault: it must not trip circuit breakers."""


class SourceProvider(Protocol):
    name: ClassVar[str]

    async def fetch(
        self, topic: TopicConfig, params: dict, http: httpx.AsyncClient
    ) -> list[ProviderItem]: ...
