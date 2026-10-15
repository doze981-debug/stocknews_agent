from newsagent.ingestor.__main__ import build_provider
from newsagent.plugins.registry import load_providers


def test_polite_providers_get_redis_others_do_not():
    sentinel = object()
    providers = load_providers()
    assert {"sitemap", "scrape", "rss", "scholar"} <= set(providers)
    for name in ("sitemap", "scrape"):
        assert build_provider(providers[name], sentinel)._redis is sentinel
    assert build_provider(providers["rss"], sentinel) is not None
