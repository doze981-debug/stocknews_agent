from importlib.metadata import entry_points
from typing import Any

from newsagent.plugins.provider import SourceProvider

GROUP = "newsagent.providers"


def load_providers() -> dict[str, type[SourceProvider]]:
    out: dict[str, type[SourceProvider]] = {}
    for ep in entry_points(group=GROUP):
        cls = ep.load()
        if getattr(cls, "name", None) != ep.name:
            raise ValueError(
                f"provider entry point {ep.name!r} -> {cls!r}: `name` ClassVar must equal "
                f"the entry point name (got {getattr(cls, 'name', None)!r})"
            )
        out[ep.name] = cls
    return out


def known_provider_names() -> set[str]:
    return {ep.name for ep in entry_points(group=GROUP)}


def build_provider(cls: type[SourceProvider], redis: Any) -> SourceProvider:
    """Instantiate a provider; those that crawl politely (sitemap, scrape, edgar) set the explicit
    ``needs_redis = True`` ClassVar and get the process-wide Redis for robots.txt caching and
    the per-domain rate limit (PoliteFetcher). The HTTP client is still passed per fetch."""
    if getattr(cls, "needs_redis", False):
        return cls(redis=redis)  # type: ignore[call-arg]
    return cls()


def build_providers(redis: Any) -> dict[str, SourceProvider]:
    """One instance per installed provider, wired the same way in every service (ingestor,
    profiler dry-run). Instances are meant to be reused for the whole process: per-instance
    rate gates (e.g. the scholar provider's arXiv gate) only work across jobs that way."""
    return {name: build_provider(cls, redis) for name, cls in load_providers().items()}
