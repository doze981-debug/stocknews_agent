import inspect

import newsagent.profiler.__main__ as profiler_main
from newsagent.plugins.registry import build_providers


def test_profiler_builds_providers_like_the_ingestor():
    """The dry-run must get needs_redis providers (sitemap, scrape, edgar) wired with Redis,
    otherwise every dry-run fetch of those catalog sources fails (shared helper)."""
    assert profiler_main.build_providers is build_providers
    assert "build_providers(redis)" in inspect.getsource(profiler_main.main)
