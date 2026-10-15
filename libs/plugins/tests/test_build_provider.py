from typing import ClassVar

from newsagent.plugins.registry import build_provider, build_providers, load_providers


def test_only_providers_with_needs_redis_get_redis():
    sentinel = object()
    providers = load_providers()
    assert {"sitemap", "scrape", "rss", "scholar", "edgar", "eurlex"} <= set(providers)
    for name in ("sitemap", "scrape", "edgar"):
        assert providers[name].needs_redis is True
        assert build_provider(providers[name], sentinel)._redis is sentinel
    for name in set(providers) - {"sitemap", "scrape", "edgar"}:
        assert not getattr(providers[name], "needs_redis", False)
        build_provider(providers[name], sentinel)  # constructed without redis: must not raise


def test_redis_param_alone_does_not_inject():
    class Sneaky:
        name: ClassVar[str] = "sneaky"

        def __init__(self, redis=None):
            self.redis = redis

    assert build_provider(Sneaky, object()).redis is None


def test_build_providers_injects_redis():
    sentinel = object()
    built = build_providers(sentinel)
    assert set(built) == set(load_providers())
    for name in ("sitemap", "scrape", "edgar"):
        assert built[name]._redis is sentinel
