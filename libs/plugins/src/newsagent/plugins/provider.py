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
    """The site's robots.txt forbids the fetch. Not a fault: it must not trip circuit breakers.

    `temporary` marks the RFC 9309 "unavailable" case (robots.txt answered 5xx/429): the fetch
    is refused for now, but the source is not forbidden (spec 5.5 disables only the latter).
    """

    def __init__(self, message: str = "disallowed by robots.txt", *, temporary: bool = False):
        super().__init__(message)
        self.temporary = temporary


class SourceProvider(Protocol):
    name: ClassVar[str]

    async def fetch(
        self, topic: TopicConfig, params: dict, http: httpx.AsyncClient
    ) -> list[ProviderItem]: ...
