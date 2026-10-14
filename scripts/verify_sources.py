"""Verify that every source of the catalog seed still answers with the expected format.

Usage:
    uv run python scripts/verify_sources.py [--file config/sources_seed.yaml]

Prints a table ``id | status | n_items | error`` and exits 1 when an ``active`` entry fails.
Disabled/degraded entries are reported but never fail the run. A valid feed with zero items is
reported ``ok`` with the note ``empty feed`` (some feeds, e.g. arXiv, are empty between
announcements). Meant for the periodic check on the VPS; all fetches go through the netguard client.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import feedparser
import httpx
from newsagent.common.netguard import make_http_client
from newsagent.common.settings import get_settings
from newsagent.contracts.topics import SourceSpec, load_sources_seed

DEFAULT_FILE = "config/sources_seed.yaml"
CONCURRENCY = 5


@dataclass(frozen=True)
class Result:
    id: str
    status: str  # "ok" | "error"
    n_items: int
    error: str = ""


def _target_url(spec: SourceSpec) -> str:
    feeds = spec.config.get("feeds")
    if feeds:
        return str(feeds[0])
    return str(spec.config.get("url", ""))


def _walk(data: object, dotted: str) -> object:
    for part in dotted.split("."):
        if not isinstance(data, dict) or part not in data:
            raise ValueError(f"missing JSON key {dotted!r}")
        data = data[part]
    return data


def _count_feed(content: bytes) -> int:
    parsed = feedparser.parse(content)
    if not parsed.entries and not (parsed.version and parsed.feed):
        raise ValueError("response is not an RSS/Atom feed")
    return len(parsed.entries)


def _count_api(response: httpx.Response, expect: str) -> int:
    if expect == "reachable":
        return 1
    value = _walk(response.json(), expect)
    return len(value) if isinstance(value, list | dict) else 1


async def check_source(client: httpx.AsyncClient, spec: SourceSpec) -> Result:
    url = _target_url(spec)
    if not url:
        return Result(spec.id, "error", 0, "no url in config")
    try:
        response = await client.get(url, follow_redirects=True)
        if response.status_code != 200:
            return Result(spec.id, "error", 0, f"HTTP {response.status_code}")
        if spec.access == "rss":
            n = _count_feed(response.content)
            return Result(spec.id, "ok", n, "empty feed" if n == 0 else "")
        return Result(spec.id, "ok", _count_api(response, str(spec.config.get("expect", ""))))
    except Exception as exc:  # noqa: BLE001 - report any failure per source
        return Result(spec.id, "error", 0, f"{type(exc).__name__}: {exc}"[:200])


async def run(specs: Sequence[SourceSpec], client: httpx.AsyncClient) -> int:
    sem = asyncio.Semaphore(CONCURRENCY)

    async def one(spec: SourceSpec) -> Result:
        async with sem:
            return await check_source(client, spec)

    results = await asyncio.gather(*(one(s) for s in specs))
    print("id | status | n_items | error")
    failed = 0
    for spec, r in zip(specs, results, strict=True):
        print(f"{r.id} | {r.status} | {r.n_items} | {r.error}")
        if r.status != "ok" and spec.status == "active":
            failed += 1
    print(f"{len(specs)} sources, {failed} active failures", file=sys.stderr)
    return 1 if failed else 0


async def amain(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", default=DEFAULT_FILE)
    args = parser.parse_args(argv)
    specs = load_sources_seed(Path(args.file))
    async with make_http_client(get_settings()) as client:
        return await run(specs, client)


if __name__ == "__main__":
    sys.exit(asyncio.run(amain()))
