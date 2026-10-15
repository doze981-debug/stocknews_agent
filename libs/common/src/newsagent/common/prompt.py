"""Helpers for untrusted text interpolated into LLM prompts (spec 7.4)."""


def prompt_safe(value: str) -> str:
    """Untrusted text interpolated inside a delimited prompt block: angle brackets are
    replaced with look-alike characters so it can never close (or open) a block such as
    <subject>, <items>, <topics> or <article>."""
    return value.replace("<", "‹").replace(">", "›")
