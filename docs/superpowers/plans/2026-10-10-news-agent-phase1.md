# News Agent — Fase 1: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Stack event-driven funzionante end-to-end (scheduler → ingestor → enricher → store, più sink-alert, sink-digest, api) che gira con `docker compose up` in locale e su VPS.

**Architecture:** Monorepo `uv` workspace con namespace package `newsagent.*`. Librerie condivise (`contracts`, `common`, `plugins`), provider come plugin a entry point, 7 servizi che comunicano via Redis Streams e persistono in Postgres. Una sola immagine Docker, un entrypoint per servizio (`python -m newsagent.<servizio>`).

**Tech Stack:** Python 3.12 · uv · Pydantic v2 + pydantic-settings · redis-py asyncio · SQLAlchemy 2 Core + asyncpg · Alembic · httpx · tenacity · feedparser · trafilatura · py3langid · litellm · FastAPI + uvicorn · aiohttp (health server dei worker) · APScheduler 3.x · Jinja2 · aiosmtplib · structlog · prometheus-client · pytest + pytest-asyncio · respx · fakeredis · testcontainers.

**Spec:** `docs/superpowers/specs/2026-10-10-news-agent-design.md`

## Global Constraints

- Python `>=3.12`; nessun file `newsagent/__init__.py` (namespace package condiviso tra i membri del workspace).
- Tutti i datetime sono timezone-aware UTC; un datetime naive in input è un errore di validazione.
- Ogni evento ha `schema_version: Literal[1] = 1`; serializzazione JSON in un singolo campo stream `data`.
- Stream: `news.jobs`, `news.raw`, `news.links`, `news.enriched`, `news.alerts`, `news.dlq`; `MAXLEN ~ 100000`.
- At-least-once: un messaggio va in DLQ dopo **5** consegne; reaper ogni **60 s**, `min_idle` **300 000 ms**.
- Dedup esatta: chiave Redis `seen:{article_id}` (set di topic_id), TTL **7 giorni**.
- Near-dup: SimHash 64 bit, shingle di 3 token, Hamming **≤ 3**, LSH 4 bande × 16 bit, finestra **48 h**. Hash delle feature con `hashlib.blake2b(digest_size=8)`, MAI `hash()` (randomizzato per processo).
- LLM: temperatura 0, timeout **30 s**, fallback su modello secondario, testo inviato troncato a **4000** caratteri, versione `llm=<model>;prompt=<prompt_id>`; senza LLM `enrichment_version="none"`.
- Budget LLM: chiave `llm_cost:{YYYY-MM-DD}` (UTC); a **≥80%** alert operativo, a **100%** LLM solo per topic `priority: high`.
- HTTP verso provider: retry tenacity backoff esponenziale + jitter, max **4** tentativi; circuit breaker **5** errori consecutivi → pausa **600 s**; full-text timeout **15 s**.
- Ogni servizio espone su porta **8080**: `/health`, `/ready`, `/metrics`.
- Log JSON structlog con campi `service`, `trace_id`, `article_id` quando disponibile.
- Test senza rete: fixture registrate (respx). Test `@pytest.mark.integration` usano Redis/Postgres reali: se sono impostate `TEST_REDIS_URL` / `TEST_DATABASE_URL` le fixture usano quelle istanze (servizi nativi), altrimenti avviano testcontainers (serve Docker).
- **Dopo ogni modifica al codice che tocca un servizio, rebuild dell'immagine** (`docker compose -f deploy/compose.yml build`) prima di considerare concluso il task che introduce o modifica il Dockerfile/compose (Task 20 in poi).
- Commit in Conventional Commits, in inglese.

## Delta rispetto alla spec (da applicare alla spec nel Task 1)

1. **Un solo `deploy/Dockerfile`** (la spec §4 dice "ognuno: Dockerfile" e anche "un'unica immagine"): vince l'immagine unica.
2. **Nuovo stream `news.links`** con evento `TopicLink`: quando un articolo già visto arriva da un nuovo topic, l'ingestor non lo ripubblica (eviterebbe una seconda chiamata LLM) ma emette solo il link; `store` inserisce la riga in `article_topics` (§8.1 della spec).
3. **Rilevanza calcolata sui topic candidati** = `{topic con keyword_score > 0} ∪ {topic con source_domain in trusted_domains}`; agli altri topic la rilevanza è 0.
4. Nuovi campi di config: `trusted_domains` (topic), `provider_limits` (globale), `digest_min_relevance` (default 0.5).

## Review Focus

1. **Feed RSS malformato** (date non parsabili, entry senza link o titolo, encoding errato): il provider salta le entry invalide, imposta `published_at=None` se la data non si legge e non solleva mai eccezioni per una singola entry → test nel Task 9.
2. **Titoli patologici** (vuoti, solo emoji o punteggiatura, > 1000 caratteri, misti it/en): canonicalizzazione e SimHash non devono crashare, mentre un titolo vuoto dopo la normalizzazione fa scartare l'item all'ingestor → test nei Task 3, 4 e 12.
3. **API esposta su VPS senza chiave**: con `ENV=prod` e `API_KEY` vuota il servizio non parte; le richieste senza header `X-API-Key` corretto ricevono 401 → test nel Task 17.
4. **`topics.yaml` modificato con un errore** (provider sconosciuto, tenant inesistente) e reload via SIGHUP: lo scheduler tiene la config precedente, logga l'errore e non si ferma → test nel Task 13.
5. **Output LLM sporco** (JSON non valido, rilevanza fuori da [0,1], topic non richiesti, sentiment testuale): i valori vengono clampati e i topic non richiesti scartati. Il JSON invalido conta come fallimento → si passa al fallback → altrimenti `"none"` → test nel Task 15.

---

## File structure

```
pyproject.toml                      # workspace + dev deps + pytest/ruff config
conftest.py                         # fixture integration: pg_url, redis_url (testcontainers)
alembic.ini
migrations/env.py, migrations/versions/0001_initial.py
libs/contracts/src/newsagent/contracts/
  events.py   config.py   bus.py   streams.py
libs/common/src/newsagent/common/
  settings.py  logging.py  metrics.py  health.py  healthcheck.py
  urls.py  simhash.py  ratelimit.py  circuit.py  budget.py  worker.py  notify.py
  db/schema.py  db/engine.py  db/repository.py
libs/plugins/src/newsagent/plugins/
  provider.py  registry.py  http.py
providers/{rss,gdelt,finnhub}/src/newsagent/providers/<name>/__init__.py
services/<svc>/src/newsagent/<svc>/__main__.py + moduli specifici
  svc ∈ scheduler, ingestor, enricher, store, api, sink_alert, sink_digest
config/topics.yaml  config/prompts/enrich_v1.md  config/prompts/digest_v1.md
deploy/Dockerfile  compose.yml  compose.prod.yml  compose.e2e.yml  prometheus.yml  .env.example
tests/e2e/  tests/golden/  scripts/eval_golden.py
```

I test vivono in `<membro>/tests/`; `testpaths` nel `pyproject.toml` root li include tutti.

---

### Task 1: Scaffolding monorepo + contratti eventi

**Files:**
- Create: `pyproject.toml`, `.gitignore`, `libs/contracts/pyproject.toml`, `libs/contracts/src/newsagent/contracts/{__init__.py,events.py,streams.py}`
- Modify: `docs/superpowers/specs/2026-10-10-news-agent-design.md` (applica i 4 punti del "Delta")
- Test: `libs/contracts/tests/test_events.py`

**Interfaces:**
- Produces (`newsagent.contracts.streams`): `JOBS="news.jobs"`, `RAW="news.raw"`, `LINKS="news.links"`, `ENRICHED="news.enriched"`, `ALERTS="news.alerts"`, `DLQ="news.dlq"`, `MAXLEN=100_000`.
- Produces (`newsagent.contracts.events`): `UtcDatetime` (Annotated che rifiuta i naive), `FetchJob(job_id, topic_id, provider, params: dict, requested_at)`, `RawArticle` (campi della spec §6), `TopicLink(article_id, topic_id, linked_at)`, `Entity`, `EnrichedArticle` (spec §6), `AlertCandidate(article_id, topic_id, tenant, title, url, relevance: float, cluster_id, enriched_at)`, `DeadLetter(stream, message_id, payload: dict, error, attempts: int, failed_at)`. Tutti con `schema_version: Literal[1] = 1` e `model_config = ConfigDict(extra="forbid", frozen=True)`.

- [ ] **Step 1: Crea il workspace.** Root `pyproject.toml` con `[tool.uv.workspace] members = ["libs/*", "providers/*", "services/*"]`, `requires-python = ">=3.12"`, dev group (`pytest`, `pytest-asyncio`, `respx`, `fakeredis`, `testcontainers[postgres,redis]`, `ruff`), `[tool.pytest.ini_options] asyncio_mode="auto"`, markers `integration`, `e2e`, `testpaths` su tutti i `*/*/tests`. Ogni membro usa hatchling con `packages = ["src/newsagent"]`. Esegui `uv python install 3.12 && uv sync --all-packages`. Output atteso: nessun errore.

- [ ] **Step 2: Scrivi i test falliti**

```python
def test_raw_article_roundtrip(): # model_validate_json(a.model_dump_json()) == a
def test_naive_datetime_rejected(): # RawArticle(..., ingested_at=datetime(2026,1,1)) -> ValidationError
def test_extra_field_rejected(): # extra="forbid"
def test_schema_version_mismatch_rejected(): # payload con schema_version=2 -> ValidationError
def test_enriched_bounds(): # sentiment=1.5 -> ValidationError; relevance {"t": -0.1} -> ValidationError
```

- [ ] **Step 3: Verifica che falliscano.** `uv run pytest libs/contracts -v` → FAIL (ImportError).
- [ ] **Step 4: Implementa `events.py` e `streams.py`.** Bounds: `Entity.confidence ∈ [0,1]`, `relevance` valori ∈ `[0,1]`, `sentiment ∈ [-1,1]`.
- [ ] **Step 5: Verifica che passino.** `uv run pytest libs/contracts -v` → PASS.
- [ ] **Step 6: Applica il "Delta" alla spec.**
- [ ] **Step 7: Commit** — `feat(contracts): workspace scaffolding and event contracts`

---

### Task 2: Config topic agnostica

**Files:**
- Create: `libs/contracts/src/newsagent/contracts/config.py`, `config/topics.yaml`
- Test: `libs/contracts/tests/test_config.py`

**Interfaces:**
- Produces: `DigestConfig(cron: str, tz: str, channels: list[str])`, `TenantConfig(id, alert_channels: list[str], digest: DigestConfig | None)`, `ProviderLimit(rate_per_minute: float, burst: int)`, `TopicConfig(id, tenant, description, priority: Literal["high","normal"]="normal", queries: list[str], keywords_must_any: list[str]=[], entities: list[str]=[], trusted_domains: list[str]=[], languages: list[str], schedule: str, alert_threshold: float, alerts_per_hour: int, digest_min_relevance: float, providers: dict[str, dict])`, `TopicsConfig(tenants, topics, provider_limits: dict[str, ProviderLimit])` con i metodi `topic(id) -> TopicConfig`, `tenant(id) -> TenantConfig`, `topics_for_tenant(tenant_id) -> list[TopicConfig]`.
- Produces: `load_topics(path: Path, known_providers: set[str] | None = None) -> TopicsConfig` — fonde `defaults` in ogni topic (i valori del topic vincono), poi valida.
- Default `provider_limits` (sovrascrivibili da YAML): `rss: 120/min burst 10`, `gdelt: 12/min burst 1`, `finnhub: 50/min burst 5` (commento nel YAML: "verificare contro i limiti documentati del provider").
- Default topic: `languages=[en]`, `schedule="*/15 * * * *"`, `alert_threshold=0.85`, `alerts_per_hour=5`, `digest_min_relevance=0.5`.

- [ ] **Step 1: Scrivi i test falliti**

```python
def test_defaults_merged(tmp_path): # topic senza schedule eredita "*/15 * * * *"; alert_threshold override del topic vince
def test_unknown_tenant_rejected(tmp_path): # ValueError che contiene "tenant"
def test_duplicate_topic_id_rejected(tmp_path)
def test_unknown_provider_rejected(tmp_path): # known_providers={"rss"} e topic con "gdelt" -> ValueError "gdelt"
def test_bad_channel_format_rejected(tmp_path): # "slack:me" o "telegram" -> ValueError (formato "telegram|email:<nome>")
def test_invalid_cron_rejected(tmp_path): # "61 * * * *" -> ValueError (valida con apscheduler CronTrigger.from_crontab)
def test_example_config_loads(): # load_topics(Path("config/topics.yaml"), {"rss","gdelt","finnhub"})
```

- [ ] **Step 2: Verifica che falliscano.** `uv run pytest libs/contracts/tests/test_config.py -v` → FAIL.
- [ ] **Step 3: Implementa `config.py`** e scrivi `config/topics.yaml` con il topic `fed-rates` della spec §5 più `priority: high`.
- [ ] **Step 4: Verifica che passino.**
- [ ] **Step 5: Commit** — `feat(contracts): topics config with validation`

---

### Task 3: Canonicalizzazione URL e article_id

**Files:**
- Create: `libs/common/pyproject.toml`, `libs/common/src/newsagent/common/urls.py`
- Test: `libs/common/tests/test_urls.py`

**Interfaces:**
- Produces: `canonicalize_url(url: str) -> str`, `article_id_for(canonical_url: str) -> str` (`sha256(...).hexdigest()[:32]`), `source_domain(url: str) -> str` (host senza `www.`). `canonicalize_url` solleva `ValueError` per schema diverso da http/https o host mancante.

- [ ] **Step 1: Scrivi i test falliti**

```python
@pytest.mark.parametrize("a,b", [
  ("HTTPS://WWW.Example.com/a/?utm_source=x&b=2&a=1#frag", "https://example.com/a?a=1&b=2"),
  ("https://example.com/a/", "https://example.com/a"),
  ("https://example.com/?fbclid=1&gclid=2&ref=tw", "https://example.com/"),
  ("https://example.com/path?q=caffè", "https://example.com/path?q=caff%C3%A8"),
])
def test_canonicalize(a, b)
def test_root_keeps_slash(): # "https://example.com" -> "https://example.com/"
def test_article_id_stable(): # stesso valore tra due run; len == 32
def test_rejects_non_http(): # "ftp://x", "javascript:alert(1)", "notaurl" -> ValueError
def test_very_long_url(): # url di 5000 caratteri -> non solleva
```

- [ ] **Step 2: Verifica che falliscano.**
- [ ] **Step 3: Implementa con `urllib.parse`.** Parametri rimossi: prefisso `utm_` più `fbclid`, `gclid`, `ref`. Query string ordinata e ri-encodata con `urlencode(..., quote_via=quote)`.
- [ ] **Step 4: Verifica che passino.**
- [ ] **Step 5: Commit** — `feat(common): url canonicalization and article ids`

---

### Task 4: SimHash e bande LSH

**Files:**
- Create: `libs/common/src/newsagent/common/simhash.py`
- Test: `libs/common/tests/test_simhash.py`

**Interfaces:**
- Produces: `normalize_tokens(title: str) -> list[str]` (lowercase, NFKC, punteggiatura rimossa, stopword en+it rimosse con un set interno di circa 80 parole), `simhash64(title: str) -> int | None` (`None` se non restano token), `hamming(a: int, b: int) -> int`, `bands(h: int) -> list[int]` (4 interi da 16 bit, dal meno significativo).

```python
# algoritmo (non determinato dalle firme)
shingles = [" ".join(toks[i : i + 3]) for i in range(len(toks) - 2)] or toks
v = [0] * 64
for s in shingles:
    x = int.from_bytes(blake2b(s.encode(), digest_size=8).digest(), "big")
    for i in range(64):
        v[i] += 1 if (x >> i) & 1 else -1
return sum(1 << i for i in range(64) if v[i] > 0)
```

- [ ] **Step 1: Scrivi i test falliti**

```python
def test_identical_titles_zero_distance()
def test_near_duplicate_within_3(): # due coppie di titoli near-dup reali -> hamming <= 3 (coppie fissate come da nota sotto)
def test_different_news_far(): # due coppie di notizie diverse -> hamming > 10
def test_empty_or_symbols_returns_none(): # "", "!!!", "🔥🔥" -> None
def test_deterministic_across_processes(): # subprocess python -c che stampa simhash64("x y z w") == valore in-process
def test_bands_reconstruct(): # sum(b << (16*i)) == h ; 4 bande
def test_pigeonhole(): # per h e h' con hamming<=3 almeno una banda uguale (property test su 1000 coppie random)
```

Nota per `test_near_duplicate_within_3`: scegli le coppie dopo aver eseguito l'implementazione. Usa titoli realistici che differiscono per 1-2 parole, finché il test non diventa una regressione stabile. La soglia 3 viene poi tarata sul golden set (Task 21).

- [ ] **Step 2: Verifica che falliscano.**
- [ ] **Step 3: Implementa.**
- [ ] **Step 4: Verifica che passino.**
- [ ] **Step 5: Commit** — `feat(common): simhash and lsh bands`

---

### Task 5: Settings, logging, metriche, health server

**Files:**
- Create: `libs/common/src/newsagent/common/{settings.py,logging.py,metrics.py,health.py,healthcheck.py}`
- Test: `libs/common/tests/test_settings.py`, `libs/common/tests/test_health.py`

**Interfaces:**
- Produces: `Settings(BaseSettings)` con campi (env var maiuscole): `env: Literal["dev","prod"]="dev"`, `service_name: str`, `redis_url`, `database_url`, `topics_path: Path = Path("config/topics.yaml")`, `prompts_dir: Path = Path("config/prompts")`, `llm_model: str`, `llm_fallback_model: str | None`, `llm_daily_budget_usd: float = 2.0`, `llm_mock_response: str | None = None` (solo test/e2e), `api_key: str = ""`, `telegram_bot_token: str = ""`, `telegram_chats: dict[str,str] = {}`, `smtp_host`, `smtp_port: int = 587`, `smtp_user`, `smtp_password`, `smtp_from`, `email_recipients: dict[str,str] = {}`, `finnhub_api_key: str = ""`, `http_timeout_s: float = 15`, `digest_output_dir: Path = Path("/data/digests")`, `health_port: int = 8080`. Funzione `get_settings() -> Settings` (cache).
- Produces (`settings.py`): `utcnow() -> datetime` (`datetime.now(UTC)`), usato come `clock` di default in tutti i servizi.
- Produces: `configure_logging(service: str) -> None`; `bind_context(**kw)` / `clear_context()` (wrapper di structlog contextvars).
- Produces (`metrics.py`, oggetti prometheus): `ARTICLES_FETCHED{provider}`, `PROVIDER_ERRORS{provider}`, `CIRCUIT_OPEN{provider}` (Gauge), `CONSUMER_LAG{stream,group}` (Gauge), `DLQ_DEPTH` (Gauge), `ENRICH_LATENCY_S` (Histogram, bucket 5,15,30,60,120,300,600,1800), `LLM_COST_USD_TODAY` (Gauge), `DEDUP_EXACT`, `DEDUP_NEAR`, `MESSAGES_PROCESSED{stream,result}`.
- Produces: `async def start_health_server(port: int, ready_checks: dict[str, Callable[[], Awaitable[bool]]]) -> aiohttp.web.AppRunner` — `/health` → 200 `{"status":"ok"}`; `/ready` → 200 se tutti i check sono True, altrimenti 503 con il dettaglio; `/metrics` → `generate_latest()`.
- Produces: `healthcheck.py` eseguibile come `python -m newsagent.common.healthcheck` → exit 0 se `GET http://127.0.0.1:8080/health` risponde 200 entro 3 s (usato da Docker, l'immagine slim non ha curl).

- [ ] **Step 1: Scrivi i test falliti**

```python
def test_settings_from_env(monkeypatch): # TELEGRAM_CHATS='{"me":"123"}' -> dict
async def test_health_ok(aiohttp_unused_port)   # /health 200
async def test_ready_503_when_check_false()       # body contiene il nome del check fallito
async def test_metrics_exposes_counters()         # "articles_fetched_total" in body
```

- [ ] **Step 2: Verifica che falliscano.** → **Step 3: Implementa.** → **Step 4: Verifica che passino.**
- [ ] **Step 5: Commit** — `feat(common): settings, logging, metrics, health server`

---

### Task 6: EventBus su Redis Streams + worker loop (DLQ, reaper, shutdown)

**Files:**
- Create: `libs/contracts/src/newsagent/contracts/bus.py`, `libs/common/src/newsagent/common/worker.py`, `conftest.py` (root)
- Test: `libs/common/tests/test_bus_integration.py` (marker `integration`)

**Interfaces:**
- Produces (`bus.py`):
  ```python
  class Message(NamedTuple): id: str; payload: dict; attempts: int
  class EventBus(Protocol):
      async def publish(self, stream: str, event: BaseModel) -> str
      async def ensure_group(self, stream: str, group: str) -> None          # MKSTREAM, ignora BUSYGROUP
      async def read(self, stream: str, group: str, consumer: str, count: int = 10, block_ms: int = 5000) -> list[Message]  # attempts=1
      async def ack(self, stream: str, group: str, msg_id: str) -> None
      async def reclaim(self, stream: str, group: str, consumer: str, min_idle_ms: int, count: int = 100) -> list[Message]  # XAUTOCLAIM; attempts = times_delivered da XPENDING
      async def dead_letter(self, stream: str, group: str, msg: Message, error: str) -> None  # publish DeadLetter su DLQ + ack
      async def lag(self, stream: str, group: str) -> int
  class RedisStreamsBus(EventBus): def __init__(self, redis: Redis)
  ```
  `publish` usa `XADD stream MAXLEN ~ 100000 * data <json>`. Lo `trace_id` del contesto structlog, se presente, va aggiunto come campo stream `trace_id`; `read` lo rimette nel contesto con `bind_context`.
- Produces (`worker.py`):
  ```python
  Handler = Callable[[dict], Awaitable[None]]
  async def process_once(bus, stream, group, consumer, handler, *, max_attempts=5, min_idle_ms=300_000, reclaim: bool = False) -> int  # ritorna n. messaggi gestiti
  async def run_consumer(bus, stream, group, consumer, handler, *, stop: asyncio.Event, max_attempts=5, reclaim_every_s=60, min_idle_ms=300_000) -> None
  def install_signal_handlers(stop: asyncio.Event) -> None   # SIGTERM, SIGINT
  ```
  Regole: handler ok → `ack` + `MESSAGES_PROCESSED{result="ok"}`. Eccezione → log con stacktrace, **nessun ack** (il messaggio resta pending). Messaggio reclamato con `attempts > max_attempts` → `dead_letter` senza chiamare l'handler. `ValidationError` del payload → `dead_letter` subito (poison message, riprovare non serve). `run_consumer` alterna `read` a `reclaim` ogni `reclaim_every_s`, aggiorna `CONSUMER_LAG` e, su `stop`, finisce il batch in corso ed esce.
- Produces (`conftest.py` root): fixture session-scoped `redis_url` (`TEST_REDIS_URL` se impostata, altrimenti testcontainers `RedisContainer("redis:7-alpine")`) e `pg_url` (`TEST_DATABASE_URL` se impostata, altrimenti `PostgresContainer("postgres:16-alpine")`; + `alembic upgrade head`, aggiunto nel Task 7). Ogni test riceve un DB/Redis pulito (`FLUSHDB`; `TRUNCATE` delle tabelle).

- [ ] **Step 1: Scrivi i test falliti (integration)**

```python
async def test_publish_read_ack(bus): # dopo ack, read non ritorna nulla e XPENDING è vuoto
async def test_failed_handler_stays_pending_then_reclaimed(bus): # handler solleva; process_once(reclaim=True, min_idle_ms=0) lo ripassa con attempts==2
async def test_dlq_after_max_attempts(bus): # handler sempre KO, max_attempts=5, min_idle_ms=0 -> dopo 5 consegne il 6° giro scrive DLQ con attempts==6 e il messaggio non è più pending; handler chiamato esattamente 5 volte
async def test_poison_payload_goes_to_dlq_immediately(bus)
async def test_graceful_stop(bus): # stop.set() durante handler lento -> run_consumer termina dopo aver ackato il messaggio in corso
async def test_trace_id_propagated(bus)
```

- [ ] **Step 2: Verifica che falliscano.** `uv run pytest -m integration libs/common/tests/test_bus_integration.py -v` → FAIL.
- [ ] **Step 3: Implementa** `bus.py` e `worker.py`.
- [ ] **Step 4: Verifica che passino.**
- [ ] **Step 5: Commit** — `feat(bus): redis streams event bus with dlq and reaper`

---

### Task 7: Schema Postgres, migrazione, repository point-in-time

**Files:**
- Create: `alembic.ini`, `migrations/env.py`, `migrations/versions/0001_initial.py`, `libs/common/src/newsagent/common/db/{schema.py,engine.py,repository.py}`
- Modify: `conftest.py` (fixture `pg_url`, `conn`)
- Test: `libs/common/tests/test_repository_integration.py`

**Interfaces:**
- Produces: tabelle SQLAlchemy Core in `schema.py` identiche alla spec §7, più gli indici della spec. `migrations/env.py` legge `DATABASE_URL`.
- Produces: `create_engine(url: str) -> AsyncEngine` (driver asyncpg).
- Produces (`repository.py`, tutte `async`, primo argomento `conn: AsyncConnection`):
  - `insert_article(conn, raw: RawArticle) -> bool` (True se nuovo; inserisce anche `article_topics` per `raw.topic_ids` con `ON CONFLICT DO NOTHING`)
  - `add_article_topic(conn, article_id: str, topic_id: str) -> None`
  - `insert_cluster(conn, article_id, cluster_id, is_canonical: bool, first_seen_at: datetime) -> None` (`ON CONFLICT DO NOTHING`)
  - `insert_enrichment(conn, e: EnrichedArticle) -> bool`
  - `was_delivered(conn, sink, target_id, tenant) -> bool`; `record_delivery(conn, sink, target_id, tenant, status: str, detail: dict) -> None` (upsert)
  - `last_delivery_at(conn, sink, tenant) -> datetime | None`
  - `query_articles(conn, *, topic_ids: list[str] | None = None, since: datetime | None = None, until: datetime | None = None, as_of: datetime | None = None, enrichment_version: str | None = None, canonical_only: bool = False, min_relevance: tuple[str, float] | None = None, limit: int = 100) -> list[ArticleView]`
  - `cluster_sizes(conn, cluster_ids: list[str]) -> dict[str, int]`
- Produces: `ArticleView` (Pydantic): tutti i campi di `articles` + `topic_ids`, `cluster_id`, `is_canonical`, `enrichment_version`, `enriched_at`, `lang`, `entities`, `relevance`, `sentiment` (i campi di enrichment sono `None` se non visibili).

Regola point-in-time in `query_articles`: con `as_of` filtra `articles.ingested_at <= as_of` e sceglie l'enrichment con `enriched_at <= as_of` (versione = `enrichment_version` se data, altrimenti la più recente con `DISTINCT ON (article_id) ORDER BY enriched_at DESC`). Senza `as_of` vale `now()`. `since/until` filtrano su `ingested_at`. Ordinamento `ingested_at DESC`.

- [ ] **Step 1: Scrivi i test falliti (integration)**

```python
async def test_insert_article_idempotent(conn): # 3 inserimenti -> 1 riga, ritorni True, False, False
async def test_second_topic_adds_link(conn)
async def test_enrichment_versions_coexist(conn): # due versioni stesso articolo -> 2 righe
async def test_as_of_excludes_future_enrichment(conn): # enriched_at = t+10min; as_of=t -> enrichment None, articolo presente
async def test_as_of_excludes_future_ingestion(conn)
async def test_as_of_picks_latest_visible_version(conn)
async def test_canonical_only_and_min_relevance(conn)
async def test_delivery_idempotent(conn)
async def test_migration_downgrade_upgrade(pg_url): # alembic downgrade base && upgrade head senza errori
```

- [ ] **Step 2: Verifica che falliscano.** → **Step 3: Implementa.** → **Step 4: Verifica che passino.**
- [ ] **Step 5: Commit** — `feat(db): schema, migration and point-in-time repository`

---

### Task 8: Interfaccia provider, registry, HTTP con retry, rate limit, circuit breaker

**Files:**
- Create: `libs/plugins/pyproject.toml`, `libs/plugins/src/newsagent/plugins/{provider.py,registry.py,http.py}`, `libs/common/src/newsagent/common/{ratelimit.py,circuit.py}`
- Test: `libs/plugins/tests/test_registry.py`, `libs/plugins/tests/test_http.py`, `libs/common/tests/test_ratelimit.py`, `libs/common/tests/test_circuit.py`

**Interfaces:**
- Produces (`provider.py`):
  ```python
  class ProviderItem(BaseModel): url: str; title: str; summary: str | None = None; published_at: UtcDatetime | None = None; payload: dict = {}
  class SourceProvider(Protocol):
      name: ClassVar[str]
      async def fetch(self, topic: TopicConfig, params: dict, http: httpx.AsyncClient) -> list[ProviderItem]
  class ProviderError(Exception)
  ```
- Produces: `load_providers() -> dict[str, type[SourceProvider]]` (entry point group `"newsagent.providers"`), `known_provider_names() -> set[str]`.
- Produces: `async def get_with_retry(http: httpx.AsyncClient, url: str, **kw) -> httpx.Response` — retry su `httpx.TransportError` e status 429/5xx, `wait_exponential_jitter(initial=1, max=30)`, 4 tentativi. Altri 4xx → `ProviderError` subito, senza retry.
- Produces: `TokenBucket(redis, key: str, rate_per_minute: float, burst: int)` con `async def acquire(self, timeout_s: float = 60) -> None` (script Lua atomico; attende con sleep; `TimeoutError` oltre `timeout_s`).
- Produces: `CircuitBreaker(redis, name: str, threshold: int = 5, cooldown_s: int = 600)` con `async is_open() -> bool`, `async record_success()`, `async record_failure()`. Aggiorna `CIRCUIT_OPEN{provider}`.

- [ ] **Step 1: Scrivi i test falliti** (fakeredis per bucket e breaker, respx per http)

```python
async def test_retry_on_503_then_ok()          # 2x503 poi 200 -> 3 chiamate
async def test_no_retry_on_404()               # ProviderError, 1 chiamata
async def test_gives_up_after_4()              # 4 chiamate poi eccezione
async def test_bucket_allows_burst_then_waits() # burst=2, rate 60/min: 2 acquire immediati, il 3° attende ~1s (usa clock iniettabile)
async def test_breaker_opens_after_5_and_closes_after_cooldown() # clock iniettabile
async def test_breaker_success_resets_counter()
def test_registry_lists_installed_providers()  # dopo Task 9-11; qui testa con un entry point finto via monkeypatch di importlib.metadata.entry_points
```

- [ ] **Step 2: Verifica che falliscano.** → **Step 3: Implementa.** `TokenBucket` e `CircuitBreaker` accettano un parametro `clock: Callable[[], float] = time.time` per i test. → **Step 4: Verifica che passino.**
- [ ] **Step 5: Commit** — `feat(plugins): provider interface, registry, retries, rate limit, breaker`

---

### Task 9: Provider RSS (incl. Google News e RSSHub)

**Files:**
- Create: `providers/rss/pyproject.toml` (entry point `rss = "newsagent.providers.rss:RssProvider"`), `providers/rss/src/newsagent/providers/rss/__init__.py`
- Test: `providers/rss/tests/test_rss.py`, `providers/rss/tests/fixtures/{valid.xml,malformed.xml,atom.xml}`

**Interfaces:**
- Consumes: `SourceProvider`, `ProviderItem`, `get_with_retry`, `TopicConfig`.
- Produces: `RssProvider.fetch(topic, params, http)`. `params`: `feeds: list[str]` (opzionale), `google_news: bool = False`. Con `google_news` aggiunge, per ogni coppia (query, lingua), `https://news.google.com/rss/search?q={quote(query)}&hl={lang}&gl={GL}&ceid={GL}:{lang}` con `GL = {"en":"US","it":"IT"}` (lingua non mappata → salta e logga warning). Parsing con `feedparser.parse` dentro `asyncio.to_thread`. `published_at` da `published_parsed` o `updated_parsed` → UTC. `payload` = `{"feed": url, "guid": entry.get("id")}`. Un feed che fallisce non blocca gli altri: errore loggato, si continua. Se **tutti** i feed falliscono → `ProviderError`.

- [ ] **Step 1: Scrivi i test falliti** (respx serve le fixture)

```python
async def test_parses_valid_feed()             # n item atteso, title/url/published_at corretti e tz-aware
async def test_atom_feed()
async def test_malformed_entries_skipped()     # entry senza link o senza titolo saltate; data illeggibile -> published_at None; nessuna eccezione
async def test_google_news_urls_built()        # queries ["Federal Reserve"], languages [en,it] -> 2 URL esatti richiesti
async def test_one_feed_down_others_ok()
async def test_all_feeds_down_raises()
```

- [ ] **Step 2: Verifica che falliscano.** → **Step 3: Implementa.** → **Step 4: Verifica che passino.**
- [ ] **Step 5: Commit** — `feat(providers): rss provider with google news support`

---

### Task 10: Provider GDELT

**Files:**
- Create: `providers/gdelt/pyproject.toml` (entry point `gdelt`), `providers/gdelt/src/newsagent/providers/gdelt/__init__.py`
- Test: `providers/gdelt/tests/test_gdelt.py`, `providers/gdelt/tests/fixtures/artlist.json`

**Interfaces:**
- Produces: `GdeltProvider.fetch`. Endpoint `https://api.gdeltproject.org/api/v2/doc/doc`, parametri `mode=ArtList`, `format=json`, `maxrecords=75`, `sort=DateDesc`, `timespan=params.get("timespan","1h")`. Query: le query del topic tra virgolette (se contengono spazi), unite con ` OR ` e racchiuse tra parentesi, seguite da `(sourcelang:english OR sourcelang:italian)`. Mappa lingue `{"en":"english","it":"italian"}`; con una sola lingua niente parentesi. `published_at` da `seendate` (`%Y%m%dT%H%M%SZ`, UTC). `payload` = item originale.
- Una risposta non-JSON (GDELT restituisce testo in caso di errore di query) → `ProviderError` con i primi 200 caratteri del body.

- [ ] **Step 1: Scrivi i test falliti**

```python
def test_build_query(): # queries ["Federal Reserve","FOMC"], langs [en,it] -> '("Federal Reserve" OR FOMC) (sourcelang:english OR sourcelang:italian)'
async def test_parses_artlist()
async def test_non_json_raises_provider_error()
async def test_empty_articles_ok()             # {"articles": []} o {} -> []
```

- [ ] **Step 2–4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(providers): gdelt doc api provider`

---

### Task 11: Provider Finnhub

**Files:**
- Create: `providers/finnhub/pyproject.toml` (entry point `finnhub`), `providers/finnhub/src/newsagent/providers/finnhub/__init__.py`
- Test: `providers/finnhub/tests/test_finnhub.py` + fixture JSON

**Interfaces:**
- Produces: `FinnhubProvider.fetch`. Token da `get_settings().finnhub_api_key`; se vuoto → `ProviderError("FINNHUB_API_KEY missing")`. `params.category` (default `general`) → `GET https://finnhub.io/api/v1/news?category=...&token=...`. Se `params.company_news` è true, per ogni `topic.entities` → `GET /api/v1/company-news?symbol=X&from=<oggi-2g>&to=<oggi>`. Mappatura: `headline→title`, `summary→summary`, `datetime` (unix) → `published_at` UTC, `payload` = item originale (senza token). Dedup per URL dentro la stessa risposta.
- Il token non deve mai comparire nei log: testa che un `ProviderError` su 401 non contenga il token.

- [ ] **Step 1: Scrivi i test falliti** (`test_general_news`, `test_company_news_per_entity`, `test_missing_key`, `test_token_not_in_error`).
- [ ] **Step 2–4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(providers): finnhub provider`

---

### Task 12: Servizio ingestor

**Files:**
- Create: `services/ingestor/pyproject.toml`, `services/ingestor/src/newsagent/ingestor/{__main__.py,service.py}`
- Test: `services/ingestor/tests/test_ingestor.py`

**Interfaces:**
- Consumes: `FetchJob`, `RawArticle`, `TopicLink`, `load_providers`, `TokenBucket`, `CircuitBreaker`, `canonicalize_url`, `article_id_for`, `source_domain`, `run_consumer`.
- Produces: `class Ingestor: def __init__(self, bus, redis, config: TopicsConfig, providers: dict[str, SourceProvider], http: httpx.AsyncClient, clock=utcnow)`, `async def handle_job(self, payload: dict) -> None`.

Logica di `handle_job`:
1. Valida `FetchJob`. Topic o provider sconosciuto → log warning e ritorno (ack).
2. Breaker aperto → log, ritorno.
3. `await bucket.acquire()` (chiave `rl:{provider}`, limiti da `config.provider_limits`).
4. `items = await provider.fetch(...)`. Su `ProviderError` o eccezione: `record_failure`, `PROVIDER_ERRORS++`, ritorno **senza rilanciare** (il prossimo ciclo schedulato riprova). Se ok: `record_success`.
5. Per ogni item: titolo vuoto dopo `.strip()` o URL non canonicalizzabile → skip. Poi `SADD seen:{id} topic_id` + `EXPIRE 7d`:
   - `SADD` = 0 → `DEDUP_EXACT++`, skip;
   - `SADD` = 1 e `SCARD` = 1 → publish `RawArticle(topic_ids=[topic_id], ingested_at=clock())` su `news.raw`;
   - `SADD` = 1 e `SCARD` > 1 → publish `TopicLink` su `news.links`.
6. `ARTICLES_FETCHED{provider} += n`.

`__main__.py`: settings, logging, Redis, bus, `ensure_group(JOBS, "ingestor")`, health server con ready-check di Redis, `run_consumer` con `consumer=hostname`.

- [ ] **Step 1: Scrivi i test falliti** (fakeredis, bus fake in-memory che registra i publish, provider fake)

```python
async def test_new_article_published_once()        # stesso job 2 volte -> 1 RawArticle
async def test_second_topic_emits_topic_link()
async def test_provider_error_records_failure_no_raise()
async def test_breaker_open_skips_fetch()
async def test_empty_title_and_bad_url_skipped()    # "", "   ", "javascript:x"
async def test_ingested_at_from_clock_not_published_at()
```

- [ ] **Step 2–4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(ingestor): job consumer with dedup, rate limit and breaker`

---

### Task 13: Servizio scheduler

**Files:**
- Create: `services/scheduler/pyproject.toml`, `services/scheduler/src/newsagent/scheduler/{__main__.py,service.py}`
- Test: `services/scheduler/tests/test_scheduler.py`

**Interfaces:**
- Produces: `class LeaderLock(redis, key="scheduler:leader", instance_id: str, ttl_ms=30_000)` con `async acquire_or_renew() -> bool` (Lua: `SET NX PX`, oppure `PEXPIRE` se il valore è uguale a `instance_id`) e `async release()`.
- Produces: `class Scheduler: def __init__(self, bus, lock: LeaderLock, topics_path: Path, known_providers: set[str])`, `def build_jobs(self, config: TopicsConfig) -> list[tuple[str, str, str]]` (topic_id, provider, cron), `async def emit(self, topic_id: str, provider: str) -> None` (pubblica `FetchJob` solo se leader; `params = topic.providers[provider]`, `job_id = uuid4().hex`), `def reload(self) -> bool` (rilegge il file: in caso di errore logga e mantiene la config precedente, ritorna False; se ok rischedula, ritorna True).
- Cron interpretati in UTC (`CronTrigger.from_crontab(expr, timezone="UTC")`). Rinnovo del lock ogni 10 s. SIGHUP → `reload()`.

- [ ] **Step 1: Scrivi i test falliti**

```python
def test_build_jobs_topic_x_provider()             # fed-rates con 3 provider -> 3 job
async def test_emit_only_when_leader()             # due Scheduler, stesso Redis: solo uno pubblica
async def test_lock_failover()                     # il leader non rinnova; dopo ttl l'altro acquisisce
def test_reload_bad_config_keeps_previous(tmp_path) # riscrive yaml con provider sconosciuto -> reload() False, build_jobs invariato
def test_reload_good_config_applies(tmp_path)
```

- [ ] **Step 2–4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(scheduler): leader-locked cron scheduler with hot reload`

---

### Task 14: Enricher — full-text, lingua, clustering, prefiltro

**Files:**
- Create: `services/enricher/pyproject.toml`, `services/enricher/src/newsagent/enricher/{fulltext.py,cluster.py,prefilter.py}`
- Test: `services/enricher/tests/{test_fulltext.py,test_cluster.py,test_prefilter.py}`

**Interfaces:**
- Produces: `async def fetch_fulltext(http, url: str, timeout_s: float = 15) -> str | None` (`trafilatura.extract` in `to_thread`; qualunque errore → `None`).
- Produces: `def detect_lang(text: str) -> str | None` (py3langid; testo sotto 20 caratteri → `None`).
- Produces: `class ClusterIndex(redis, window_s: int = 172_800, max_distance: int = 3)` con `async def assign(self, article_id: str, title: str) -> tuple[str, bool]` → `(cluster_id, is_canonical)`. Chiavi: `lsh:{band_idx}:{band_val}` (set di article_id, TTL window) e `sh:{article_id}` (hash `{h, cluster_id}`, TTL window). Raccoglie i candidati dalle 4 bande e sceglie quello a distanza minima ≤ 3 → `(suo cluster_id, False)`; altrimenti `(article_id, True)`. Registra sempre sé stesso. `simhash64` uguale a `None` → `(article_id, True)` senza registrare. Incrementa `DEDUP_NEAR` sui match.
- Produces: `def keyword_scores(text: str, topics: list[TopicConfig]) -> dict[str, int]`. Termini = `keywords_must_any ∪ queries`, case-insensitive con word boundary; più `entities`, case-sensitive con word boundary. Valore = numero di termini distinti trovati.
- Produces: `def candidate_topics(scores: dict[str,int], domain: str, topics: list[TopicConfig]) -> list[str]` = topic con score > 0 ∪ topic che hanno `domain` in `trusted_domains`.

Limite noto, da documentare in un docstring: due near-dup elaborati in parallelo da due repliche possono risultare entrambi canonici. È accettato per la fase 1.

- [ ] **Step 1: Scrivi i test falliti**

```python
async def test_fulltext_extracts(respx_mock)       # html fixture -> testo contiene il paragrafo atteso
async def test_fulltext_timeout_returns_none()
def test_detect_lang_it_en()
async def test_first_is_canonical_second_joins()   # due titoli near-dup (coppia del Task 4)
async def test_different_news_new_cluster()
async def test_emoji_title_canonical_not_registered()
def test_keyword_word_boundary()                    # "fed" non matcha "federated"; "Fed" matcha
def test_entity_case_sensitive()                    # "SPY" sì, "spy" no
def test_trusted_domain_candidate()
```

- [ ] **Step 2–4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(enricher): fulltext, language, clustering, prefilter`

---

### Task 15: Enricher — LLM, budget, alert, re-enrich, servizio

**Files:**
- Create: `libs/common/src/newsagent/common/budget.py`, `services/enricher/src/newsagent/enricher/{llm.py,service.py,__main__.py}`, `config/prompts/enrich_v1.md`
- Test: `libs/common/tests/test_budget.py`, `services/enricher/tests/{test_llm.py,test_service.py}`

**Interfaces:**
- Produces (`budget.py`): `class LlmBudget(redis, daily_usd: float, clock=utcnow)` con `async spent() -> float`, `async add(usd: float) -> None` (`INCRBYFLOAT llm_cost:{date}`, TTL 3 giorni, aggiorna `LLM_COST_USD_TODAY`; al primo superamento dell'80% logga `budget_warning` una volta al giorno usando la chiave `llm_warn:{date}` con NX), `async allows(priority: str) -> bool` (sotto il 100% True; oltre, True solo se `priority=="high"`).
- Produces (`llm.py`):
  ```python
  class LlmResult(BaseModel): entities: list[Entity]; relevance: dict[str, float]; sentiment: float | None; model: str
  class LlmEnricher:
      def __init__(self, model: str, fallback: str | None, prompt_path: Path, budget: LlmBudget, mock_response: str | None = None)
      prompt_id: str   # stem del file, es. "enrich_v1"
      async def enrich(self, title: str, text: str, topics: list[TopicConfig]) -> LlmResult | None  # None = entrambi i modelli falliti
      async def summarize(self, prompt_path: Path, variables: dict[str, str]) -> str | None  # testo libero, stessa logica fallback/budget; usato dal Task 19
  ```
  Chiamata: `litellm.acompletion(model, messages, temperature=0, timeout=30, response_format={"type":"json_object"}, mock_response=mock_response)`. Il prompt (`enrich_v1.md`, placeholder `{title}`, `{text}`, `{topics}` dove topics = righe `id: description`) chiede un JSON `{"entities":[{type,value,confidence}], "relevance":{topic_id: float}, "sentiment": float}`. Sanitizzazione: clamp di relevance in [0,1] e sentiment in [-1,1], scarta i topic non richiesti, sentiment non numerico → None, entity con type sconosciuto → `"other"`. JSON invalido o eccezione → si prova il fallback; se fallisce anche quello → `None`. Costo con `litellm.completion_cost(completion_response=resp)` → `budget.add` (con mock il costo è 0).
- Produces (`service.py`): `class EnricherService: def __init__(self, bus, redis, config, http, cluster: ClusterIndex, llm: LlmEnricher, budget: LlmBudget, clock=utcnow)`, `async def handle_raw(self, payload: dict) -> None`, `async def process_reenrich(self, max_items: int = 50) -> int`.

Pipeline di `handle_raw`:
1. `fetch_fulltext` → `detect_lang` → `cluster.assign`.
2. Testo = title + summary + body, troncato a 4000 caratteri.
3. `cands = candidate_topics(...)`.
4. Se `cands` è vuoto → `relevance={}`, `entities=[]`, `enrichment_version="none"`.
5. Altrimenti, se `budget.allows(max priority dei candidati)` → `llm.enrich(..., topics=cands)`:
   - risultato ok → `enrichment_version=f"llm={res.model};prompt={llm.prompt_id}"`;
   - `None` → `"none"` + `LPUSH reenrich:queue <RawArticle json>` (lista limitata a 10 000 con `LTRIM`).
6. Budget esaurito e nessun candidato high → `"none"`, nessuna coda.
7. Publish `EnrichedArticle`; osserva `ENRICH_LATENCY_S`.
8. Se `is_canonical`, per ogni topic con `relevance ≥ topic.alert_threshold` → publish `AlertCandidate(tenant=topic.tenant)`.

`process_reenrich`: gira ogni 600 s nel `__main__`; fa `RPOP` fino a `max_items`, riesegue l'enrichment LLM e pubblica un nuovo `EnrichedArticle` con lo stesso `cluster_id` (letto da `sh:{article_id}`; se scaduto usa `article_id`, `is_canonical=False`). Si ferma al primo fallimento e rimette l'item in coda.

- [ ] **Step 1: Scrivi i test falliti** (litellm con `mock_response`, fakeredis, bus fake)

```python
async def test_budget_allows_and_blocks()          # daily 1.0; add 1.0 -> allows("normal") False, allows("high") True
async def test_budget_warning_once()
async def test_llm_valid_json()                    # mock '{"entities":[{"type":"ticker","value":"SPY","confidence":0.9}],"relevance":{"fed-rates":0.9},"sentiment":-0.2}'
async def test_llm_sanitizes()                     # relevance 1.7 -> 1.0; topic "altro" scartato; sentiment "negative" -> None; type "company" -> "other"
async def test_llm_invalid_json_uses_fallback()    # primario mock "not json", fallback valido -> model == fallback
async def test_llm_both_fail_returns_none()
async def test_summarize_returns_text_and_charges_budget()
async def test_no_candidates_no_llm_call()         # spy: llm.enrich non chiamato, version "none"
async def test_llm_fail_queues_reenrich()
async def test_alert_only_canonical_above_threshold()
async def test_reenrich_publishes_new_version()
```

- [ ] **Step 2–4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(enricher): llm enrichment with budget, fallback, alerts, re-enrich`

---

### Task 16: Servizio store

**Files:**
- Create: `services/store/pyproject.toml`, `services/store/src/newsagent/store/{__main__.py,service.py}`
- Test: `services/store/tests/test_store_integration.py`

**Interfaces:**
- Produces: `class StoreService(engine)` con `async handle_enriched(payload: dict) -> None` (una transazione: `insert_article`, `insert_cluster(first_seen_at=raw.ingested_at)`, `insert_enrichment`) e `async handle_link(payload: dict) -> None` (`add_article_topic`).
- `__main__`: due `run_consumer` concorrenti (`ENRICHED`/group `store` e `LINKS`/group `store`), ready-check su Redis e Postgres (`SELECT 1`).

- [ ] **Step 1: Scrivi i test falliti (integration)**

```python
async def test_enriched_persisted()
async def test_enriched_idempotent_x3()            # 1 riga in ogni tabella
async def test_link_before_article_is_fine()       # article_topics senza FK: link arrivato prima dell'articolo resta valido
async def test_reenrich_adds_version_keeps_cluster()
```

- [ ] **Step 2–4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(store): idempotent persistence consumer`

---

### Task 17: Servizio API

**Files:**
- Create: `services/api/pyproject.toml`, `services/api/src/newsagent/api/{__main__.py,app.py}`
- Test: `services/api/tests/test_api_integration.py`

**Interfaces:**
- Produces: `def create_app(settings: Settings, engine, bus, redis, config_loader: Callable[[], TopicsConfig]) -> FastAPI`.
- All'avvio: `settings.env=="prod"` con `api_key` vuota → `RuntimeError` (il container non parte).
- Auth: se `api_key` è valorizzata, tutte le route tranne `/health`, `/ready` e `/metrics` richiedono `X-API-Key` (confronto con `secrets.compare_digest`) → altrimenti 401.
- Route:
  - `GET /articles` — query: `topic_id`, `tenant` (risolto in topic_ids via config), `since`, `until`, `as_of`, `enrichment_version`, `canonical_only`, `limit` (1–500, default 100) → `list[ArticleView]`
  - `GET /dlq?limit=50` → voci del DLQ (`XREVRANGE`) con `message_id`
  - `POST /dlq/{message_id}/replay` → ripubblica `payload` sullo `stream` originale, `XDEL` dal DLQ → 202; id inesistente → 404
  - `POST /jobs` body `{topic_id, provider?}` → pubblica un `FetchJob` per il provider indicato o per tutti → 202 `{"job_ids": [...]}`; topic sconosciuto → 404
  - `GET /health`, `GET /ready`, `GET /metrics` (aggiorna `DLQ_DEPTH` con `XLEN` prima di servire)
- `__main__`: uvicorn su `0.0.0.0:8080`.

- [ ] **Step 1: Scrivi i test falliti** (httpx `ASGITransport`, Postgres e Redis testcontainers)

```python
def test_prod_without_key_fails_startup()
async def test_401_without_key() ; async def test_200_with_key() ; async def test_health_public()
async def test_articles_as_of()                    # stessa regola del Task 7, via HTTP
async def test_tenant_filter()
async def test_limit_bounds()                      # limit=0 o 501 -> 422
async def test_dlq_replay_roundtrip()
async def test_jobs_trigger_all_providers()
```

- [ ] **Step 2–4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(api): query, dlq replay and job trigger endpoints`

---

### Task 18: Notifier + servizio sink-alert

**Files:**
- Create: `libs/common/src/newsagent/common/notify.py`, `services/sink_alert/pyproject.toml`, `services/sink_alert/src/newsagent/sink_alert/{__main__.py,service.py}`
- Test: `libs/common/tests/test_notify.py`, `services/sink_alert/tests/test_sink_alert.py`

**Interfaces:**
- Produces (`notify.py`): `class Notifier(Protocol): async def send(self, channel: str, subject: str, text: str, html: str | None = None) -> None`; `TelegramNotifier(http, bot_token, chats: dict[str,str])` (POST `https://api.telegram.org/bot{token}/sendMessage`, `parse_mode="HTML"` con testo escapato, troncato a 4096 caratteri); `EmailNotifier(smtp settings, recipients: dict[str,str])` (aiosmtplib, multipart text+html); `MultiNotifier(by_kind: dict[str, Notifier])` che instrada `"telegram:me"` / `"email:me"`. Canale non configurato → `ValueError`.
- Produces (`service.py`): `class AlertSink(engine, redis, config, notifier, clock=utcnow)` con `async handle(payload: dict) -> None`:
  1. `was_delivered("alert", article_id, tenant)` → skip.
  2. Cooldown cluster: `SET alert_cl:{topic_id}:{cluster_id} 1 NX EX 21600`; chiave già presente → skip.
  3. Rate: `INCR alerts:{topic_id}:{YYYYMMDDHH}` (EX 3600); oltre `alerts_per_hour` → skip e log.
  4. Invia su ogni canale in `tenant.alert_channels` (testo: titolo, topic, relevance con 2 decimali, URL).
  5. `record_delivery(status="sent")`. Errore di invio → eccezione rilanciata (retry e DLQ dal worker; la chiave di cooldown va cancellata prima di rilanciare).

- [ ] **Step 1: Scrivi i test falliti**

```python
async def test_telegram_payload_and_truncation(respx_mock)  # testo 5000 char -> 4096; "<" escapato
async def test_routing_unknown_channel_raises()
async def test_alert_sent_and_recorded()                    # integration
async def test_duplicate_alert_not_resent()
async def test_cluster_cooldown()
async def test_rate_limit_per_hour()                        # alerts_per_hour=2 -> 3° skip
async def test_send_failure_clears_cooldown_and_raises()
```

- [ ] **Step 2–4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(sink-alert): telegram/email alerts with cooldown and rate limit`

---

### Task 19: Servizio sink-digest

**Files:**
- Create: `services/sink_digest/pyproject.toml`, `services/sink_digest/src/newsagent/sink_digest/{__main__.py,service.py,templates/digest.md.j2,templates/digest.html.j2}`, `config/prompts/digest_v1.md`
- Test: `services/sink_digest/tests/test_digest_integration.py`

**Interfaces:**
- Produces: `class DigestBuilder(engine, config, llm: LlmEnricher | None, budget, notifier, output_dir: Path, clock=utcnow)` con `async def build(self, tenant_id: str, window_end: datetime | None = None) -> DigestResult | None` e `async def run_and_send(self, tenant_id: str) -> bool`.
- `DigestResult(digest_id: str, markdown: str, html: str, paths: list[Path], n_items: int)`, con `digest_id = f"{tenant}:{window_end:%Y%m%d%H%M}"`.
- Finestra: da `last_delivery_at("digest", tenant)` oppure da `window_end - 24h`, fino a `window_end`. Per ogni topic del tenant: `query_articles(topic_ids=[t], since, until=window_end, as_of=window_end, canonical_only=True, min_relevance=(t, topic.digest_min_relevance))`, top 10 per relevance, `cluster_sizes` per mostrare "N fonti". Sintesi LLM per topic via `llm.summarize(prompt_path=prompts_dir/"digest_v1.md", variables={"topic": description, "items": <titoli+summary dei top item>})` (3-5 frasi) solo se `budget.allows("normal")`; altrimenti la sezione esce senza sintesi.
- Nessun item in tutti i topic → `None` (non invia nulla).
- Render Jinja2: HTML con `autoescape=True`. File scritti in `output_dir/{tenant}/{YYYY-MM-DD_HHMM}.{md,html}`.
- `run_and_send`: idempotente via `was_delivered("digest", digest_id, tenant)`; invia su `tenant.digest.channels` (email: subject `"News digest {tenant} {data}"`, html + testo md).
- `__main__`: APScheduler con un job per tenant (`CronTrigger.from_crontab(cron, timezone=tenant.digest.tz)`); CLI `--once --tenant X` esegue `run_and_send` ed esce (usata nell'E2E).

- [ ] **Step 1: Scrivi i test falliti (integration)**

```python
async def test_digest_groups_by_topic_with_source_count()
async def test_window_from_last_delivery()
async def test_excludes_non_canonical_and_low_relevance()
async def test_html_escapes_titles()                # titolo "<script>" -> "&lt;script&gt;" in html
async def test_no_items_returns_none()
async def test_run_and_send_idempotent()
async def test_no_summary_when_budget_exhausted()
```

- [ ] **Step 2–4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(sink-digest): scheduled per-tenant digest`

---

### Task 20: Docker e Compose (locale, prod, observability)

**Files:**
- Create: `deploy/Dockerfile`, `deploy/compose.yml`, `deploy/compose.prod.yml`, `deploy/prometheus.yml`, `deploy/.env.example`, `.dockerignore`

**Interfaces:**
- `Dockerfile`: multi-stage. Builder `python:3.12-slim` con uv copiato da `ghcr.io/astral-sh/uv:<versione>` (pin alla versione riportata da `uv --version` al momento dell'implementazione) → `uv sync --frozen --no-dev --all-packages`. Runtime `python:3.12-slim`, utente non root `app`, `WORKDIR /app`, copia `.venv`, `config/`, `migrations/`, `alembic.ini`. `ENV PATH=/app/.venv/bin:$PATH`. `HEALTHCHECK` con `python -m newsagent.common.healthcheck`.
- `compose.yml`:
  - `redis:7-alpine` (`--appendonly yes --appendfsync everysec`, volume) e `postgres:16-alpine` (volume, healthcheck `pg_isready`);
  - `rsshub` (immagine `diygod/rsshub`, pinnata a un tag specifico);
  - `migrate` (`alembic upgrade head`, `restart: "no"`);
  - i 7 servizi con la stessa immagine `newsagent:local`, `command: python -m newsagent.<svc>`, `depends_on` migrate `service_completed_successfully`, redis/postgres `service_healthy`, `env_file: .env`, `restart: unless-stopped`; volume `digests:/data/digests` su sink_digest;
  - solo `api` espone `8080:8080` (in locale);
  - profilo `observability`: prometheus (scrape `:8080/metrics` di ogni servizio) + grafana.
- `compose.prod.yml` (override):
  - `deploy.resources.limits.memory` (servizi Python 256M, rsshub 512M, postgres 512M, redis 128M);
  - api esposta solo su `127.0.0.1:8080` (reverse proxy a carico dell'utente);
  - servizio `backup` (`prodrigestivill/postgres-backup-local`, `SCHEDULE=@daily`, `BACKUP_KEEP_DAYS=7`);
  - `ENV=prod`.
- `.env.example`: tutte le variabili del Task 5 con commento; nessun segreto reale.

- [ ] **Step 1: Build.** `docker compose -f deploy/compose.yml build` → exit 0.
- [ ] **Step 2: Avvio.** `docker compose -f deploy/compose.yml up -d` con `.env` copiato da `.env.example` (`LLM_MOCK_RESPONSE` valorizzato) → dopo 60 s, `docker compose ps` mostra tutti i servizi `healthy` e `migrate` `exited (0)`.
- [ ] **Step 3: Verifica prod config.** `docker compose -f deploy/compose.yml -f deploy/compose.prod.yml config` → exit 0; con `ENV=prod` e `API_KEY` vuota il container `api` termina con il messaggio del Task 17.
- [ ] **Step 4: Commit** — `build: dockerfile and compose for local and prod`

---

### Task 21: E2E smoke + harness golden set

**Files:**
- Create: `deploy/compose.e2e.yml`, `tests/e2e/feed.xml`, `tests/e2e/topics_e2e.yaml`, `tests/e2e/test_smoke.py`, `tests/golden/README.md`, `tests/golden/articles.jsonl`, `scripts/eval_golden.py`
- Test: `tests/e2e/test_smoke.py` (marker `e2e`), `scripts/tests/test_eval_golden.py`

**Interfaces:**
- `compose.e2e.yml`: aggiunge `fixtures` (`nginx:alpine`, serve `tests/e2e/feed.xml`) e monta `topics_e2e.yaml` come `/app/config/topics.yaml`. Il topic `e2e` usa provider `rss` con feed `http://fixtures/feed.xml`, tenant `e2e` con canale email puntato a un servizio `mailpit` (aggiunto nell'override). Imposta `LLM_MOCK_RESPONSE` con relevance 0.95 per `e2e` e `API_KEY=e2e`.
- `test_smoke.py`:
  1. `POST /jobs {"topic_id":"e2e"}`;
  2. polling di `GET /articles?topic_id=e2e` fino a 60 s → l'articolo del feed è presente con `enrichment_version` che inizia con `llm=`;
  3. `docker compose exec sink_digest python -m newsagent.sink_digest --once --tenant e2e` → exit 0;
  4. l'API di mailpit mostra 1 email il cui body contiene il titolo;
  5. un'altra `POST /jobs` non crea duplicati (stesso conteggio).
- `tests/golden/articles.jsonl`: formato per riga `{"id", "title", "url", "text", "relevant": {topic_id: bool}, "cluster": str}`. Il task fornisce **6 righe sintetiche** (2 cluster da 2, 2 singleton) **solo per testare l'harness**. Il README spiega che i ~50 articoli reali vanno annotati dall'utente, perché nessuna annotazione può essere inventata.
- `scripts/eval_golden.py --topics config/topics.yaml --data tests/golden/articles.jsonl [--llm]` stampa JSON `{"cluster_pairwise_precision": float, "precision_at_10": {topic: float}}`. Il clustering usa `simhash64`/`hamming` offline; la rilevanza usa `LlmEnricher` (con `--llm`) oppure `keyword_scores` come baseline. Exit code 1 se `cluster_pairwise_precision < 0.90` o una `precision_at_10 < 0.70` (soglie della spec §1.3).

- [ ] **Step 1: Scrivi `test_eval_golden.py`** sui 6 record sintetici: precision pairwise calcolata a mano per un clustering noto (es. 1 coppia corretta su 2 predette → 0.5).
- [ ] **Step 2: Verifica fail → implementa `eval_golden.py` → verifica pass.**
- [ ] **Step 3: E2E.** `docker compose -f deploy/compose.yml -f deploy/compose.e2e.yml up -d --build && uv run pytest -m e2e tests/e2e -v` → PASS.
- [ ] **Step 4: Suite completa.** `uv run pytest -v` (inclusi gli `integration`) → tutto PASS; `uv run ruff check .` → nessun errore.
- [ ] **Step 5: Commit** — `test: e2e smoke and golden set evaluation harness`

---

## Note di esecuzione

- **Ambiente scelto:** sviluppo nel workspace cloud, sincronizzazione su `D:\newscraper` via `git bundle` dopo ogni task. Nel cloud i registry di container sono bloccati dalla policy di rete: i test `integration` girano su Redis 7 e Postgres 16 nativi (via `TEST_REDIS_URL` / `TEST_DATABASE_URL`). La **build Docker e l'E2E (Task 20 Step 1-3, Task 21 Step 3) vanno eseguiti su Docker Desktop di Windows o sul VPS**: il task è concluso solo quando l'utente ha confermato build e `healthy`.

- La VM locale collegata (`D:\newscraper`) ha `uv` ma **non Docker**. I Task 1-5 e 8-15 (unit) girano lì. I test `integration` (Task 6, 7, 16-19) e i Task 20-21 richiedono Docker: vanno eseguiti su Docker Desktop di Windows o sul VPS. In alternativa si può sviluppare nel workspace cloud e sincronizzare. La scelta va fatta all'avvio dell'esecuzione.
- Dopo il Task 20, ogni task successivo che modifica codice termina con `docker compose -f deploy/compose.yml build && up -d` e la verifica `healthy`.
