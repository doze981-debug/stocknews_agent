from importlib.metadata import entry_points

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
