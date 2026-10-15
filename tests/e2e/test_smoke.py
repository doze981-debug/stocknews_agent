"""End-to-end smoke test (MVP) against the full compose stack.

Run from the repo root on a FRESH stack (dedup state survives in the volumes):
    cp deploy/.env.example deploy/.env
    docker compose -f deploy/compose.yml -f deploy/compose.e2e.yml down -v
    docker compose -f deploy/compose.yml -f deploy/compose.e2e.yml up -d --build
    uv run pytest -m e2e tests/e2e -v

Scenario (plan Task 14): create a topic -> profiled (mock LLM, fixture catalog source) and
`active` -> report now -> a report with >= 1 item in mailpit -> open the first 👍 link (GET
confirm page, then POST the vote) -> `GET /v1/topics/{id}` shows `feedback.up == 1`.
scripts/live_demo.sh runs the same scenario natively (no Docker).
"""

import html
import re
import time
from collections.abc import Callable

import httpx
import pytest

pytestmark = pytest.mark.e2e

API = "http://127.0.0.1:8080"
MAILPIT = "http://127.0.0.1:8025"
ADMIN_KEY = "nsa_e2e_admin_key_0123456789abcdef"  # ADMIN_API_KEY in deploy/compose.e2e.yml
HEADERS = {"X-API-Key": ADMIN_KEY}
RECIPIENT = "e2e@example.com"
SUBJECT = "Politica monetaria BCE"
REPORT_PREFIX = f"[newsagent] {SUBJECT}"
UP_LINK_RE = re.compile(r'<a href="([^"]+)">👍</a>')
MIN_RELEVANCE = 0.6  # topics.report_min_relevance default


def poll[T](fn: Callable[[], T | None], what: str, deadline_s: float = 60, every_s: float = 2) -> T:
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


def reports_in_mailpit() -> list[dict]:
    listing = httpx.get(f"{MAILPIT}/api/v1/messages", params={"limit": 200}, timeout=10).json()
    return [
        m for m in listing.get("messages", []) if m.get("Subject", "").startswith(REPORT_PREFIX)
    ]


def test_topic_report_feedback_end_to_end():
    httpx.delete(f"{MAILPIT}/api/v1/messages", timeout=10)
    api = httpx.Client(base_url=API, headers=HEADERS, timeout=10)

    # The bootstrapped admin owns the topic; its (self-verified) email channel gets the report.
    r = api.post("/v1/me/channels", json={"kind": "email", "address": RECIPIENT})
    assert r.status_code == 201, r.text
    assert r.json()["verified"] is True

    # 1. create the topic
    r = api.post("/v1/topics", json={"subject": SUBJECT, "report_every": "15m"})
    assert r.status_code == 202, r.text
    topic_id = r.json()["id"]

    # 2. profiled by the (mock) LLM on the fixture catalog source -> active
    def active() -> dict | None:
        t = api.get(f"/v1/topics/{topic_id}").raise_for_status().json()
        assert t["status"] in ("profiling", "active"), t
        return t if t["status"] == "active" else None

    poll(active, "topic active", deadline_s=90)

    # The scheduler (30 s tick) fetches the fixture feed; wait for relevant enriched articles.
    def relevant() -> list[dict] | None:
        arts = api.get(f"/v1/topics/{topic_id}/articles").raise_for_status().json()
        ok = [a for a in arts if (a.get("relevance") or {}).get(topic_id, 0) >= MIN_RELEVANCE]
        return ok or None

    poll(relevant, "relevant enriched articles", deadline_s=120, every_s=3)

    # 3. report now (REPORT_LAG_MINUTES=0 in the e2e env)
    r = api.post(f"/v1/topics/{topic_id}/report")
    assert r.status_code == 202, r.text

    # 4. a report with at least one item in mailpit
    msgs = poll(reports_in_mailpit, "report email in mailpit", deadline_s=90)
    assert len(msgs) == 1
    full = httpx.get(f"{MAILPIT}/api/v1/message/{msgs[0]['ID']}", timeout=10).json()
    assert RECIPIENT in {a["Address"] for a in full["To"]}
    up_links = [html.unescape(u) for u in UP_LINK_RE.findall(full["HTML"])]
    assert len(up_links) >= 1, full["HTML"]

    # 5. open the first 👍 link: GET shows the confirm page (never votes), POST records it
    page = httpx.get(up_links[0], timeout=10)
    assert page.status_code == 200 and "Conferma voto" in page.text
    assert api.get(f"/v1/topics/{topic_id}").json()["feedback"] == {"up": 0, "down": 0}
    vote = httpx.post(up_links[0], timeout=10)
    assert vote.status_code == 200 and "voto registrato" in vote.text

    # 6. the vote is visible on the topic
    t = api.get(f"/v1/topics/{topic_id}").raise_for_status().json()
    assert t["feedback"]["up"] == 1
    assert t["last_reports"] and t["last_reports"][0]["status"] == "sent"
