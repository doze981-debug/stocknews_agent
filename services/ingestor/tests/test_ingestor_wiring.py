import inspect

import newsagent.ingestor.__main__ as ingestor_main
from newsagent.plugins.registry import build_providers


def test_ingestor_uses_shared_provider_wiring():
    assert ingestor_main.build_providers is build_providers
    assert "build_providers(redis)" in inspect.getsource(ingestor_main.main)
