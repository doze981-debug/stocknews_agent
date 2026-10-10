from importlib.metadata import EntryPoint
from typing import ClassVar

import pytest
from newsagent.plugins import registry


class GoodProvider:
    name: ClassVar[str] = "good"

    async def fetch(self, topic, params, http):
        return []


class BadProvider:
    name: ClassVar[str] = "other"


class NoNameProvider:
    pass


def _eps(monkeypatch, mapping):
    eps = [
        EntryPoint(name=n, value=f"{__name__}:{c}", group="newsagent.providers")
        for n, c in mapping.items()
    ]

    def fake(group=None, **kw):
        assert group == "newsagent.providers"
        return eps

    monkeypatch.setattr(registry, "entry_points", fake)


def test_registry_lists_installed_providers(monkeypatch):
    _eps(monkeypatch, {"good": "GoodProvider"})
    assert registry.load_providers() == {"good": GoodProvider}
    assert registry.known_provider_names() == {"good"}


@pytest.mark.parametrize("cls", ["BadProvider", "NoNameProvider"])
def test_registry_rejects_name_mismatch(monkeypatch, cls):
    _eps(monkeypatch, {"good": cls})
    with pytest.raises(ValueError):
        registry.load_providers()
    assert registry.known_provider_names() == {"good"}
