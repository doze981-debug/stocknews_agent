"""Prompt rendering for profile drafts and lenient pre-shaping of the LLM's JSON output."""

import json
from pathlib import Path
from string import Template

import structlog
from newsagent.common.db.topics_repo import SourceRow
from newsagent.common.prompt import prompt_safe
from newsagent.contracts.topics import MAX_DESCRIPTION, MAX_ENTITIES, MAX_QUERIES_PER_LANG

PROMPT_ID = "profile_v1"
MAX_CATALOG_LINES = 300
MAX_SOURCE_IDS = 15
MAX_FEEDS = 5
MAX_KEYWORDS = 20

log = structlog.get_logger(__name__)


def load_prompt(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _cell(value: str) -> str:
    """One table cell: single line, no column separators, no tag delimiters."""
    value = " ".join(str(value).split())
    return value.replace("|", "/").replace("<", "(").replace(">", ")")


def _subject(value: str) -> str:
    # The subject is data inside <subject>...</subject>: it must not be able to close (or
    # reopen) the block, so angle brackets are replaced with look-alike characters.
    return prompt_safe(value.strip())


def catalog_table(catalog: list[SourceRow]) -> str:
    if len(catalog) > MAX_CATALOG_LINES:
        log.warning("profile_catalog_truncated", total=len(catalog), shown=MAX_CATALOG_LINES)
    lines = [
        " | ".join(
            (
                _cell(s.id),
                _cell(s.name),
                _cell(s.family),
                _cell(",".join(s.tags)),
                _cell(",".join(s.languages)),
            )
        )
        for s in catalog[:MAX_CATALOG_LINES]
    ]
    return "\n".join(lines) if lines else "(empty catalog)"


def render_prompt(template: str, subject: str, catalog: list[SourceRow]) -> str:
    return Template(template).safe_substitute(
        subject=_subject(subject), catalog=catalog_table(catalog)
    )


def parse_llm_json(content: str) -> dict:
    """Strict JSON object (a single surrounding code fence is tolerated)."""
    text = content.strip()
    if text.startswith("```"):
        text = text.split("\n", 1)[1] if "\n" in text else ""
        text = text.rsplit("```", 1)[0]
    data = json.loads(text.strip())
    if not isinstance(data, dict):
        raise TypeError("LLM output is not a JSON object")
    return data


def _trim_list(value: object, limit: int) -> object:
    return value[:limit] if isinstance(value, list) else value


def shape_draft(data: dict, catalog_ids: set[str]) -> dict:
    """Trim over-long lists so a verbose but sensible draft is not rejected wholesale.

    Catalog ids are moved ahead of unknown ones before the 15-id cap, so invented ids never
    push real sources out; the unknown ones that remain are dropped (with a note) by
    `validate_profile`. Types are left untouched: the contract rejects anything malformed.
    """
    out = dict(data)
    desc = out.get("description")
    if isinstance(desc, str):
        out["description"] = " ".join(desc.split())[:MAX_DESCRIPTION]
    ids = out.get("source_ids")
    if isinstance(ids, list):
        known = [s for s in ids if isinstance(s, str) and s in catalog_ids]
        unknown = [s for s in ids if not (isinstance(s, str) and s in catalog_ids)]
        out["source_ids"] = (known + unknown)[:MAX_SOURCE_IDS]
    out["entities"] = _trim_list(out.get("entities", []), MAX_ENTITIES)
    out["proposed_feeds"] = _trim_list(out.get("proposed_feeds", []), MAX_FEEDS)
    out["keywords_must_any"] = _trim_list(out.get("keywords_must_any"), MAX_KEYWORDS)
    queries = out.get("queries")
    if isinstance(queries, dict):
        out["queries"] = {
            lang: _trim_list(
                [q for q in qs if not isinstance(q, str) or 2 <= len(q.strip()) <= 80]
                if isinstance(qs, list)
                else qs,
                MAX_QUERIES_PER_LANG,
            )
            for lang, qs in queries.items()
        }
    return out
