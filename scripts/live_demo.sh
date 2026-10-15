#!/usr/bin/env bash
# Native live demo of the topic manager MVP (no Docker): the MVP evidence where Docker cannot run.
#
# Uses the local Redis and Postgres, a local HTTP server for the fixture feed (allowed through
# the SSRF guard by NETGUARD_ALLOW_HOSTS, ENV=dev only), a tiny SMTP sink that writes .eml files,
# and a mocked LLM (LLM_MOCK_RESPONSE, one per service). It starts migrate, bootstrap (admin user
# + verified catalog seed) and a fixture catalog source, then api, scheduler, ingestor, enricher,
# store, sink_alert, profiler and reporter as background processes, and runs the scenario of
# tests/e2e/test_smoke.py:
#   create topic -> active -> report now -> email with >= 1 item -> GET + POST the first 👍 link
#   -> GET /v1/topics/{id} shows feedback.up == 1
# Every process is stopped on exit. Idempotent: the demo database is recreated and the demo
# Redis db is flushed on every run.
#
# Usage (from anywhere):  scripts/live_demo.sh
# Env overrides: DEMO_PG_ADMIN_DSN, DEMO_DB, DEMO_REDIS_URL, DEMO_PORT_BASE, DEMO_WORKDIR.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="$ROOT/.venv/bin/python"
PG_ADMIN_DSN="${DEMO_PG_ADMIN_DSN:-postgresql://postgres@127.0.0.1:5432/postgres}"
DB="${DEMO_DB:-newsagent_demo}"
REDIS_URL_DEMO="${DEMO_REDIS_URL:-redis://127.0.0.1:6379/14}"
BASE="${DEMO_PORT_BASE:-18080}"
API_PORT=$BASE
FIXTURE_PORT=$((BASE + 1))
SMTP_PORT_DEMO=$((BASE + 2))
WORK="${DEMO_WORKDIR:-$(mktemp -d -t newsagent-live-demo.XXXXXX)}"
ADMIN_KEY="nsa_demo_admin_key_0123456789abcdef"
SOURCE_ID="demo-fixture-feed"

[[ -x "$PY" ]] || { echo "missing $PY: run 'uv sync --all-packages' first" >&2; exit 1; }
# Safety guards: this script DROPs the database and FLUSHes the Redis db it is pointed at.
if [[ "$DB" != *_demo ]]; then
  echo "refusing to run: DEMO_DB=$DB must end with _demo (it is dropped on every run)" >&2
  exit 2
fi
if [[ ! "$REDIS_URL_DEMO" =~ ^redis://[^/]+/14$ ]]; then
  echo "refusing to run: DEMO_REDIS_URL=$REDIS_URL_DEMO must use Redis db 14 (it is flushed)" >&2
  exit 2
fi
for port in "$API_PORT" "$FIXTURE_PORT" "$SMTP_PORT_DEMO" $(seq $((BASE + 3)) $((BASE + 10))); do
  if "$PY" -c "import socket,sys; s=socket.socket(); sys.exit(s.connect_ex(('127.0.0.1',$port))!=0)"; then
    echo "port $port is busy (set DEMO_PORT_BASE)" >&2
    exit 1
  fi
done

rm -rf "$WORK/www" "$WORK/mail" "$WORK/logs"
mkdir -p "$WORK/www" "$WORK/mail" "$WORK/logs"
cd "$ROOT"

PIDS=()
cleanup() {
  local rc=$?
  for pid in "${PIDS[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
  local deadline=$((SECONDS + 10)) alive
  while :; do  # graceful stop for at most 10 s, then SIGKILL whatever is left
    alive=()
    for pid in "${PIDS[@]}"; do kill -0 "$pid" 2>/dev/null && alive+=("$pid"); done
    ((${#alive[@]} == 0 || SECONDS >= deadline)) && break
    sleep 0.2
  done
  for pid in "${alive[@]}"; do
    echo "== process $pid did not stop in 10 s: SIGKILL" >&2
    kill -KILL "$pid" 2>/dev/null || true
  done
  for pid in "${PIDS[@]}"; do wait "$pid" 2>/dev/null || true; done
  if [[ $rc -eq 0 ]]; then
    echo "== live demo PASSED (logs: $WORK/logs)"
  else
    echo "== live demo FAILED rc=$rc (logs: $WORK/logs)" >&2
    tail -n 5 "$WORK"/logs/*.log >&2 2>/dev/null || true
  fi
  exit $rc
}
trap cleanup EXIT
trap 'exit 130' INT TERM

log() { echo "== $*"; }

# --------------------------------------------------------------------------- environment
export ENV=dev
export DATABASE_URL="postgresql+asyncpg://${PG_ADMIN_DSN#postgresql://}"
DATABASE_URL="${DATABASE_URL%/*}/$DB"
export REDIS_URL="$REDIS_URL_DEMO"
export TOPICS_PATH=config/topics.yaml PROMPTS_DIR=config/prompts
export ADMIN_API_KEY="$ADMIN_KEY"
export API_KEY=""
export FEEDBACK_SECRET="demo-feedback-secret-0123456789abcdef0123"
export PUBLIC_BASE_URL="http://127.0.0.1:$API_PORT"
export NETGUARD_ALLOW_HOSTS='["127.0.0.1"]'
export SMTP_HOST=127.0.0.1 SMTP_PORT="$SMTP_PORT_DEMO" SMTP_USER="" SMTP_PASSWORD=""
export SMTP_FROM=newsagent@example.com EMAIL_RECIPIENTS='{}'
export TELEGRAM_BOT_TOKEN="" TELEGRAM_CHATS='{}'
export REPORT_LAG_MINUTES=0
unset LLM_FALLBACK_MODEL LLM_MOCK_RESPONSE  # the mock is set per service below
# Local services only: never through the sandbox/corporate proxy.
export NO_PROXY="127.0.0.1,localhost${NO_PROXY:+,$NO_PROXY}" no_proxy="127.0.0.1,localhost${no_proxy:+,$no_proxy}"

ENRICH_MOCK='{"entities": [], "relevance": {"*": 0.95}, "sentiment": 0.0}'
PROFILE_MOCK=$(cat <<EOF
{"description": "Politica monetaria della BCE: decisioni sui tassi, comunicati e discorsi.",
 "languages": ["it"],
 "queries": {"it": ["politica monetaria BCE", "tassi BCE", "Banca centrale europea"]},
 "keywords_must_any": ["BCE", "politica monetaria", "tassi", "Lagarde", "inflazione"],
 "source_ids": ["$SOURCE_ID"], "search_providers": []}
EOF
)
REPORT_MOCK="Sintesi demo: la BCE mantiene invariata la politica monetaria."

# --------------------------------------------------------------------------- fixtures
NOW_RFC822=$(date -u '+%a, %d %b %Y %H:%M:%S +0000')
FIX="http://127.0.0.1:$FIXTURE_PORT"
cat > "$WORK/www/feed.xml" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel>
<title>Demo fixture feed</title><link>$FIX/</link><description>Live demo fixtures</description>
<item><title>Demo Alpha: la BCE lascia invariati i tassi di interesse</title>
<link>$FIX/a1.html</link><guid isPermaLink="true">$FIX/a1.html</guid>
<description>Il consiglio direttivo della BCE conferma la politica monetaria.</description>
<pubDate>$NOW_RFC822</pubDate></item>
<item><title>Demo Beta: Lagarde, l'inflazione torna verso l'obiettivo</title>
<link>$FIX/a2.html</link><guid isPermaLink="true">$FIX/a2.html</guid>
<description>Discorso della presidente della BCE sulla politica monetaria.</description>
<pubDate>$NOW_RFC822</pubDate></item>
</channel></rss>
EOF
for a in a1 a2; do
  printf '<html><body><article><p>La BCE e la politica monetaria (%s).</p></article></body></html>\n' "$a" \
    > "$WORK/www/$a.html"
done
cat > "$WORK/sources_demo.yaml" <<EOF
- id: $SOURCE_ID
  name: Live demo fixture feed
  domain: 127.0.0.1
  family: press
  authority: press
  access: rss
  provider: rss
  config:
    feeds:
    - $FIX/feed.xml
  languages: [it]
  tags: [demo]
  min_interval_s: 900
  status: active
  verified: 'live-demo-fixture'
EOF

cat > "$WORK/smtp_sink.py" <<'EOF'
"""Minimal SMTP sink: accepts every message and writes it to <dir>/<n>.eml."""
import asyncio
import itertools
import pathlib
import sys

OUT = pathlib.Path(sys.argv[2])
COUNTER = itertools.count(1)


async def session(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    def send(line: str) -> None:
        writer.write((line + "\r\n").encode())

    send("220 demo-sink ESMTP")
    while line := await reader.readline():
        cmd = line.decode(errors="replace").strip().upper()
        if cmd.startswith("EHLO"):
            send("250-demo-sink")
            send("250 8BITMIME")
        elif cmd.startswith(("HELO", "MAIL", "RCPT", "RSET", "NOOP")):
            send("250 OK")
        elif cmd == "DATA":
            send("354 end with <CRLF>.<CRLF>")
            await writer.drain()
            lines = []
            while (raw := await reader.readline()) not in (b".\r\n", b".\n", b""):
                lines.append(raw[1:] if raw.startswith(b"..") else raw)
            (OUT / f"{next(COUNTER):03d}.eml").write_bytes(b"".join(lines))
            send("250 queued")
        elif cmd == "QUIT":
            send("221 bye")
            await writer.drain()
            break
        else:
            send("502 not implemented")
        await writer.drain()
    writer.close()


async def main() -> None:
    server = await asyncio.start_server(session, "127.0.0.1", int(sys.argv[1]))
    async with server:
        await server.serve_forever()


asyncio.run(main())
EOF

start() {  # start NAME HEALTH_PORT [ENV=VALUE...] -- CMD...
  local name=$1 port=$2
  shift 2
  local envs=()
  while [[ $1 != "--" ]]; do envs+=("$1"); shift; done
  shift
  env HEALTH_PORT="$port" "${envs[@]}" "$@" > "$WORK/logs/$name.log" 2>&1 &
  PIDS+=($!)
}

# --------------------------------------------------------------------------- infrastructure
log "fixtures on $FIX, SMTP sink on 127.0.0.1:$SMTP_PORT_DEMO, workdir $WORK"
start fixtures 0 -- "$PY" -m http.server "$FIXTURE_PORT" --bind 127.0.0.1 --directory "$WORK/www"
start smtp 0 -- "$PY" "$WORK/smtp_sink.py" "$SMTP_PORT_DEMO" "$WORK/mail"

log "reset database $DB and redis $REDIS_URL"
psql -q "$PG_ADMIN_DSN" -v ON_ERROR_STOP=1 -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)" \
  -c "CREATE DATABASE $DB" >/dev/null
"$PY" -c "import redis,sys; redis.Redis.from_url(sys.argv[1]).flushdb()" "$REDIS_URL"

log "migrate"
"$PY" -m alembic upgrade head > "$WORK/logs/migrate.log" 2>&1
log "bootstrap + seed-sources (verified catalog) + fixture source"
"$PY" -m newsagent.admin bootstrap
"$PY" -m newsagent.admin seed-sources
"$PY" -m newsagent.admin seed-sources --file "$WORK/sources_demo.yaml"

# --------------------------------------------------------------------------- services
log "starting services"
start api "$API_PORT" -- "$PY" -m newsagent.api
start scheduler $((BASE + 3)) -- "$PY" -m newsagent.scheduler
start ingestor $((BASE + 4)) -- "$PY" -m newsagent.ingestor
start enricher $((BASE + 5)) LLM_MOCK_RESPONSE="$ENRICH_MOCK" -- "$PY" -m newsagent.enricher
start store $((BASE + 6)) -- "$PY" -m newsagent.store
start sink_alert $((BASE + 7)) -- "$PY" -m newsagent.sink_alert
start profiler $((BASE + 8)) LLM_MOCK_RESPONSE="$PROFILE_MOCK" -- "$PY" -m newsagent.profiler
start reporter $((BASE + 9)) LLM_MOCK_RESPONSE="$REPORT_MOCK" -- "$PY" -m newsagent.reporter

# --------------------------------------------------------------------------- scenario
cat > "$WORK/scenario.py" <<'EOF'
import email
import email.policy
import html
import pathlib
import re
import sys
import time

import httpx

api_url, key, mail_dir = sys.argv[1], sys.argv[2], pathlib.Path(sys.argv[3])
SUBJECT = "Politica monetaria BCE"
UP_LINK_RE = re.compile(r'<a href="([^"]+)">👍</a>')
T0 = time.monotonic()


def step(msg: str) -> None:
    print(f"[{time.monotonic() - T0:6.1f}s] {msg}", flush=True)


def poll(fn, what: str, deadline_s: float, every_s: float = 2.0):
    end = time.monotonic() + deadline_s
    while time.monotonic() < end:
        try:
            value = fn()
        except httpx.HTTPError:
            value = None
        if value:
            return value
        time.sleep(every_s)
    sys.exit(f"FAIL: timeout after {deadline_s}s waiting for {what}")


plain = httpx.Client(trust_env=False, timeout=10)
api = httpx.Client(base_url=api_url, headers={"X-API-Key": key}, trust_env=False, timeout=10)

poll(lambda: plain.get(f"{api_url}/health").status_code == 200, "api /health", 60, 1)
step("api up")

r = api.post("/v1/me/channels", json={"kind": "email", "address": "demo@example.com"})
assert r.status_code == 201 and r.json()["verified"], r.text
step(f"admin email channel: {r.json()['address']} (verified)")

r = api.post("/v1/topics", json={"subject": SUBJECT, "report_every": "15m"})
assert r.status_code == 202, r.text
tid = r.json()["id"]
step(f"POST /v1/topics -> 202 id={tid} status={r.json()['status']}")


def active():
    t = api.get(f"/v1/topics/{tid}").json()
    if t["status"] not in ("profiling", "active"):
        sys.exit(f"FAIL: topic status {t['status']}")
    return t if t["status"] == "active" else None


t = poll(active, "topic active", 90)
ps = t["profile_summary"] or {}
step(f"topic active: profile v{ps.get('version')} by {ps.get('created_by')}, "
     f"next_report_at={t['next_runs']['next_report_at']}")


def relevant():
    arts = api.get(f"/v1/topics/{tid}/articles").json()
    ok = [a for a in arts if (a.get("relevance") or {}).get(tid, 0) >= 0.6]
    return ok or None


arts = poll(relevant, "relevant enriched articles", 150, 3)
for a in arts:
    step(f"article: {a['title']!r} relevance={a['relevance'][tid]} "
         f"version={a.get('enrichment_version')}")

r = api.post(f"/v1/topics/{tid}/report")
assert r.status_code == 202, r.text
step("POST /v1/topics/{id}/report -> 202")


def report_mail():
    for path in sorted(mail_dir.glob("*.eml")):
        msg = email.message_from_bytes(path.read_bytes(), policy=email.policy.default)
        if str(msg["Subject"]).startswith(f"[newsagent] {SUBJECT}"):
            return path, msg
    return None


path, msg = poll(report_mail, "report email", 90)
body = msg.get_body(preferencelist=("html",))
html_part = body.get_content() if body is not None else ""
links = [html.unescape(u) for u in UP_LINK_RE.findall(html_part)]
step(f"email received: {path.name} to={msg['To']} subject={msg['Subject']!r} items={len(links)}")
assert len(links) >= 1, html_part

page = plain.get(links[0])
assert page.status_code == 200 and "Conferma voto" in page.text, page.text
assert api.get(f"/v1/topics/{tid}").json()["feedback"] == {"up": 0, "down": 0}
step("GET 👍 link -> 200 confirm page (no vote recorded yet)")
vote = plain.post(links[0])
assert vote.status_code == 200 and "voto registrato" in vote.text, vote.text
step("POST 👍 link -> 200 'voto registrato'")

t = api.get(f"/v1/topics/{tid}").json()
step(f"GET /v1/topics/{{id}}: feedback={t['feedback']} "
     f"last_report={t['last_reports'][0]['status'] if t['last_reports'] else None}")
assert t["feedback"]["up"] == 1, t["feedback"]
step("SCENARIO OK")
EOF

log "scenario"
"$PY" "$WORK/scenario.py" "http://127.0.0.1:$API_PORT" "$ADMIN_KEY" "$WORK/mail"
