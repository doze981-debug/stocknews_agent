import pytest


def pytest_collection_modifyitems(config, items):
    """Skip e2e tests unless explicitly selected with ``-m e2e`` (needs the compose stack)."""
    if "e2e" in (config.getoption("-m") or ""):
        return
    skip = pytest.mark.skip(reason="e2e needs the compose stack: run with -m e2e")
    for item in items:
        if "e2e" in item.keywords:
            item.add_marker(skip)
