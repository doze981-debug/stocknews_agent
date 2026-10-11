"""End-to-end smoke test against the full compose stack.

Run (from the repo root, with deploy/.env present):
    docker compose -f deploy/compose.yml -f deploy/compose.e2e.yml up -d --build
    uv run pytest -m e2e tests/e2e -v
"""

import subprocess
import time
from collections.abc import Callable
from pathlib import Path

import httpx
import pytest

pytestmark = pytest.mark.e2e

ROOT = Path(__file__).resolve().parents[2]
API = "http://127.0.0.1:8080"
MAILPIT = "http://127.0.0.1:8025"
HEADERS = {"X-API-Key": "e2e"}
TITLES = [
    "E2E Alpha: central bank holds rates steady",
    "E2E Beta: quarterly outlook revised upward",
]
DEADLINE_S = 60


def poll[T](
    fn: Callable[[], T | None], what: str, deadline_s: float = DEADLINE_S, every_s: float = 2
) -> T:
    """Call ``fn`` until it returns a truthy value or the deadline passes."""
    end = time.monotonic() + deadline_s
    last_exc: Exception | None = None
    while time.monotonic() < end:
        try:
            value = fn()
            if value:
                return value
        except httpx.HTTPError as exc:
            last_exc = exc
        time.sleep(every_s)
    raise AssertionError(f"timeout after {deadline_s}s waiting for {what}; last error: {last_exc}")


def enriched_articles() -> list[dict]:
    r = httpx.get(f"{API}/articles", params={"topic_id": "e2e"}, headers=HEADERS, timeout=10)
    r.raise_for_status()
    return r.json()


def all_enriched() -> list[dict] | None:
    arts = enriched_articles()
    done = [a for a in arts if (a.get("enrichment_version") or "").startswith("llm=")]
    return done if len(done) >= len(TITLES) else None


def test_pipeline_end_to_end():
    r = httpx.post(f"{API}/jobs", json={"topic_id": "e2e"}, headers=HEADERS, timeout=10)
    assert r.status_code == 202

    articles = poll(all_enriched, "enriched e2e articles")
    assert {a["title"] for a in articles} >= set(TITLES)

    proc = subprocess.run(
        [
            "docker", "compose",
            "-f", "deploy/compose.yml", "-f", "deploy/compose.e2e.yml",
            "exec", "-T", "sink_digest",
            "python", "-m", "newsagent.sink_digest", "--once", "--tenant", "e2e",
        ],
        check=False,
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120,
    )  # fmt: skip
    assert proc.returncode == 0, proc.stderr

    def digest_mail() -> dict | None:
        listing = httpx.get(f"{MAILPIT}/api/v1/messages", timeout=10).json()
        messages = listing.get("messages", [])
        if not messages:
            return None
        full = httpx.get(f"{MAILPIT}/api/v1/message/{messages[0]['ID']}", timeout=10).json()
        return {"count": len(messages), "text": full.get("Text", "") + full.get("HTML", "")}

    mail = poll(digest_mail, "digest email in mailpit")
    assert mail["count"] == 1
    assert any(title in mail["text"] for title in TITLES)

    # A second job over the same feed must not create duplicates.
    before = len(enriched_articles())
    r = httpx.post(f"{API}/jobs", json={"topic_id": "e2e"}, headers=HEADERS, timeout=10)
    assert r.status_code == 202
    time.sleep(15)  # let the job flow through ingestor/enricher/store
    assert len(enriched_articles()) == before
