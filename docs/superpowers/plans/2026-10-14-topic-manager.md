# Topic Manager — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Topic gestiti a runtime da DB: argomento libero + frequenza → profilo generato e validato → raccolta continua da fonti ufficiali e di ricerca → report periodico con le sole novità, via API `/v1`.

**Architecture:** Si estende lo stack della fase 1 (branch `feat/topic-manager` da `feat/phase1`). Postgres diventa la fonte di verità dei topic (`TopicRegistry` con cache aggiornata dagli eventi `news.topics`). Si aggiungono due servizi nuovi, `profiler` e `reporter`; `reporter` sostituisce `sink_digest`. Lo `scheduler` passa a una logica guidata dal DB (`SKIP LOCKED`); `api` acquisisce le rotte `/v1`; i nuovi provider sono plugin.

**Tech Stack:** quello della fase 1 (Python 3.12, uv workspace, Pydantic v2, redis-py, SQLAlchemy 2 Core + asyncpg, Alembic, httpx/httpcore, LiteLLM, FastAPI, structlog, prometheus-client, pytest), più `selectolax` (scrape), `feedparser` (già presente) e `defusedxml` (sitemap/arXiv).

**Spec:** `docs/superpowers/specs/2026-10-11-topic-manager-design.md` (più `docs/superpowers/specs/2026-10-10-news-agent-design.md` per la fase 1)

## Milestone

- **A — MVP (Task 1-14):** topic da API, profiler (Google News + catalogo RSS + paper), scheduler dinamico, report per topic con feedback via email, sicurezza (netguard, auth, limiti), migrazione e deploy. Al termine si fa un run live con i servizi su Redis/Postgres nativi e poi E2E Docker sulla macchina dell'utente.
- **B — Fonti complete (Task 15-18):** crawling "educato" (robots, rate per dominio), provider `sitemap`, `scrape`, `edgar`, `eurlex`, notifiche sulla salute delle fonti.

## Global Constraints

- Tutti i vincoli della fase 1 restano validi: datetime UTC aware, eventi con `schema_version`, dedup, at-least-once, health su 8080, log JSON.
- Ogni `httpx.AsyncClient` dei servizi va creato con `make_http_client(...)` (netguard, Task 3). È vietato costruire client HTTP non protetti verso URL esterni.
- `report_every`: `^\d+(m|h|d)$` con minimo `15m` e massimo `7d`, oppure `cron:<5 campi>` valutato in `report_tz`. `fetch_every_s = clamp(report_period_s / 4, 900, 3600)`.
- `min_interval_s` di default:
  - RSS press 900;
  - institution 1800;
  - sitemap 1800;
  - scrape 3600;
  - research 21600;
  - filing EDGAR 1800.
- Pesi di autorevolezza: official 1.0, research 0.9, press 0.7, aggregator 0.5. Gli articoli da search provider valgono 0.7, salvo il dominio presente nel catalogo, che usa l'autorevolezza del catalogo.
- Report:
  - finestra semiaperta `(start, end]`, con `end = scheduled_at − report_lag_minutes` (default 15), **mai arrotondata**;
  - massimo 25 elementi, massimo 10 per sezione;
  - `score = relevance × w_auth × 2^(−age_h / half_life_h)`, con `half_life_h = report_period_h`.
- Profiler, vincoli di cardinalità:
  - query 3-8 per lingua, 2-80 caratteri;
  - keyword 5-20, minimo 3 caratteri;
  - entità ≤ 10, regex ticker `^[A-Z][A-Z0-9.\-]{0,9}$`;
  - `source_ids` ≤ 15;
  - `proposed_feeds` ≤ 5.
- Profiler, soglie e limiti:
  - avviso `too_narrow` con 0 match, `too_wide` con `est_items_day > 300`;
  - stima costo con `LLM_EST_COST_PER_CALL_USD` (default 0.002);
  - download feed proposti: timeout 10 s, massimo 2 MB.
- Fallback profiler: rigenerazione dopo 30 min, massimo 3 tentativi.
- Limiti per utente:
  - `max_active_topics` (default 20) → 409;
  - 10 creazioni + rigenerazioni all'ora → 429;
  - `subject` di 5-500 caratteri.
- Feedback link: HMAC-SHA256 con `FEEDBACK_SECRET`, scadenza 30 giorni, confronto in tempo costante.
- Netguard:
  - solo http/https, porte 80/443;
  - blocca loopback, privati RFC1918, link-local (incl. 169.254.169.254), CGNAT 100.64/10, multicast, riservati, IPv6 ULA/link-local e IPv4-mapped di questi;
  - dial verso l'IP già validato;
  - redirect seguiti manualmente, massimo 5, ciascuno rivalidato;
  - risposta massima 5 MB, timeout 15 s;
  - `NETGUARD_ALLOW_HOSTS` è ammesso solo con `ENV=dev`.
- Stream nuovi: `news.topics` (broadcast via XREAD), `news.profile_requests` (group `profiler`), `news.report_requests` (group `reporter`).
- Seed del catalogo: nel seed entra solo una fonte verificata, con URL reale, formato e campo `verified`. Le fonti non verificabili restano fuori.
- Dopo ogni modifica al codice dei servizi, l'immagine Docker va ricostruita (Task 14 in poi). In questo ambiente la build non è eseguibile (Ruling 3 della fase 1), quindi resta a carico dell'utente.
- Commit Conventional, in inglese. Non si toccano `docs/` se non per questo piano e la spec.

## Review Focus

1. **Argomento ambiguo, cortissimo o in lingua mista** ("AI", "BTP", "inflazione US vs EU"): il profiler produce comunque un profilo valido oppure ricade sul fallback, segnala `too_wide`/`too_narrow` e non lascia mai il topic in `profiling`. Test nel Task 8.
2. **Cambio di frequenza a topic attivo** (PATCH `1d` → `30m`): `next_report_at` viene ricalcolato da adesso e la finestra successiva parte da `last_report_window_end`, senza buchi né duplicati. Test nel Task 12.
3. **Pausa e ripresa:** in pausa non si emettono job né report; alla ripresa il primo report parte da `last_report_window_end`. Test nei Task 9 e 12.
4. **Topic eliminato con job ancora in volo:** ingestor, enricher e sink ignorano i `topic_ids` sconosciuti o eliminati senza mandarli in DLQ. Test nel Task 10.
5. **Stessa fonte di catalogo usata da topic di utenti diversi:** l'articolo è collegato a entrambi e l'utente B non vede né topic né report di A. Test nel Task 12.

---

## File structure

```
libs/contracts/src/newsagent/contracts/
  topics.py            # TopicProfile, SourceSpec, parse_report_every, fetch_every_s, next_report_after
  events.py            # + FetchJob v2, TopicEvent, ProfileRequest, ReportRequest; RawArticle/TopicLink + profile_version(s)
  streams.py           # + TOPICS, PROFILE_REQUESTS, REPORT_REQUESTS
  config.py            # TopicConfig.schedule opzionale
libs/common/src/newsagent/common/
  netguard.py          # GuardedBackend, GuardedTransport, make_http_client, UnsafeURLError
  auth.py              # hash_key, generate_key, feedback token sign/verify
  registry.py          # TopicRegistry, AddressBook
  db/schema.py         # + tabelle spec §3
  db/topics_repo.py    # CRUD utenti/chiavi/canali/topic/profili/fonti/run/report/feedback
migrations/versions/0002_topic_manager.py
services/admin/        # python -m newsagent.admin (create-user, create-key, add-channel, seed-sources, import-yaml)
services/profiler/     # nuovo servizio
services/reporter/     # nuovo servizio (sostituisce sink_digest, che viene rimosso)
providers/scholar/ providers/sitemap/ providers/scrape/ providers/edgar/ providers/eurlex/
config/sources_seed.yaml  config/prompts/profile_v1.md  config/prompts/report_v1.md
scripts/verify_sources.py
```

---

### Task 1: Contratti — profilo, frequenze, eventi nuovi

**Files:**
- Create: `libs/contracts/src/newsagent/contracts/topics.py`
- Modify: `events.py`, `streams.py`, `config.py` (in `libs/contracts/src/newsagent/contracts/`)
- Test: `libs/contracts/tests/test_topics.py`, `libs/contracts/tests/test_events_v2.py`

**Interfaces:**
- Produces (`topics.py`):
  - `TopicProfile`: campi esatti della spec §4.2, `extra="forbid"`; tutti i vincoli di cardinalità sono imposti dai validator.
  - `SourceSpec`: campi di `sources` della spec §3, senza i campi di stato.
  - `ReportSchedule(kind: Literal["interval","cron"], period_s: int | None, cron: str | None)`.
  - `parse_report_every(value: str) -> ReportSchedule`: `ValueError` fuori range o con formato errato.
  - `report_period_s(s: ReportSchedule, tz: str, now: datetime) -> int`: per `cron`, media delle prossime 5 occorrenze.
  - `fetch_every_s(s: ReportSchedule, tz: str, now: datetime) -> int`.
  - `next_report_after(s: ReportSchedule, tz: str, after: datetime) -> datetime`: UTC aware; il cron è valutato in `tz` con APScheduler `CronTrigger`.
- Produces (`events.py`):
  - `FetchJobV2(schema_version: Literal[2]=2, job_id, provider, source_id: str | None, topic_ids: list[str] (min 1), params: dict, requested_at)`;
  - `parse_fetch_job(payload: dict) -> FetchJobV2`: accetta anche la v1 convertendo `topic_id` in `[topic_id]`;
  - `TopicEvent(topic_id, owner_id: str, op: Literal["created","updated","paused","deleted","profile_activated"], version: int | None, at)`;
  - `ProfileRequest(topic_id, reason: Literal["create","regenerate"], requested_at, attempt: int = 0)`;
  - `ReportRequest(topic_id, scheduled_at)`;
  - `RawArticle` riceve `profile_versions: dict[str, int] = {}`;
  - `TopicLink` riceve `profile_version: int | None = None`.
- Produces (`streams.py`): `TOPICS="news.topics"`, `PROFILE_REQUESTS="news.profile_requests"`, `REPORT_REQUESTS="news.report_requests"`, con `maxlen_for` 10_000 per ciascuno.
- `config.py`: `TopicConfig.schedule` diventa `str = "*/15 * * * *"` (non serve più per i topic letti dal DB).

- [ ] **Step 1: Scrivi i test falliti**

```python
@pytest.mark.parametrize("v,period", [("15m",900),("2h",7200),("7d",604800)])
def test_interval_ok(v, period)
@pytest.mark.parametrize("v", ["14m","8d","0h","2x","","cron:61 * * * *"])
def test_invalid(v)                                  # ValueError
def test_fetch_every_clamped(): # 15m -> 900 ; 2h -> 1800 ; 1d -> 3600
def test_cron_next_in_tz_across_dst(): # "cron:0 8 * * *" Europe/Rome, after=2026-10-24T12:00Z -> 2026-10-25T07:00Z (CET, dopo il cambio ora)
def test_profile_limits(): # 9 query per lingua -> ValidationError ; keyword "ai" -> ValidationError ; ticker "spy" -> ValidationError ; 16 source_ids -> ValidationError
def test_fetchjob_v1_compat(): # payload v1 {topic_id:"t"} -> FetchJobV2.topic_ids == ["t"]
def test_rawarticle_old_payload_still_valid(): # payload senza profile_versions -> {}
```

- [ ] **Step 2: Verifica che falliscano.**
- [ ] **Step 3: Implementa.**
- [ ] **Step 4: Verifica che passino**, con la suite contracts completa.
- [ ] **Step 5: Commit** — `feat(contracts): topic profiles, report schedules and v2 events`

---

### Task 2: Schema DB, migrazione 0002, repository topic

**Files:**
- Modify: `libs/common/src/newsagent/common/db/schema.py`, `libs/common/src/newsagent/common/db/repository.py` (`insert_article`, `add_article_topic` scrivono `profile_version`)
- Create: `migrations/versions/0002_topic_manager.py`, `libs/common/src/newsagent/common/db/topics_repo.py`
- Test: `libs/common/tests/test_topics_repo_integration.py`

**Interfaces:**
- Tabelle, colonne, vincoli e indici esattamente come nella spec §3 (migrazione `0002`). `article_topics.profile_version` è nullable.
- Produces (`topics_repo.py`, tutte `async`, primo argomento `conn`). Modelli Pydantic di ritorno: `UserRow`, `TopicRow`, `ProfileRow`, `SourceRow`, `ReportRow`.

  Utenti, chiavi e canali:
  - `create_user(conn, email, role="user") -> UserRow`
  - `get_user_by_key_hash(conn, key_hash) -> UserRow | None` (ignora le chiavi revocate)
  - `add_api_key(conn, user_id, prefix, key_hash) -> None`
  - `add_channel(conn, user_id, kind, address, verified) -> None`
  - `list_channels(conn, user_id) -> list[tuple[str, str]]`
  - `count_users(conn) -> int`

  Topic e profili:
  - `insert_topic(conn, row: TopicRow) -> None`
  - `get_topic(conn, topic_id, owner_id: UUID | None) -> TopicRow | None` (`owner_id=None` = admin, senza filtro)
  - `list_topics(conn, owner_id: UUID | None, statuses: set[str] | None = None) -> list[TopicRow]`
  - `update_topic(conn, topic_id, **fields) -> None` (aggiorna anche `updated_at`)
  - `insert_profile(conn, topic_id, profile: TopicProfile, description, rationale, created_by, validation: dict) -> int`: nuova versione = max+1, transazionale con `SELECT … FOR UPDATE` sul topic
  - `activate_profile(conn, topic_id, version, source_ids: list[str]) -> None`: scrive `topic_sources` per quella versione e `active_profile_version`
  - `get_active_profile(conn, topic_id) -> ProfileRow | None`

  Fonti:
  - `upsert_source(conn, spec: SourceSpec, created_by) -> None`
  - `get_sources(conn, ids) -> list[SourceRow]`
  - `list_sources(conn, status: set[str] | None = None) -> list[SourceRow]`
  - `record_source_fetch(conn, source_id, started_at, finished_at, status: Literal["ok","error"], n_items, error) -> str`: aggiorna `last_success_at`, `last_nonempty_at` e `consecutive_failures`, e applica le regole `degraded` della spec §5.6. Ritorna il nuovo status.

  Run, report e feedback:
  - `add_topic_run(conn, topic_id, kind, started_at, finished_at, status, stats) -> None`
  - `insert_report(conn, row: ReportRow, items: list[tuple[int, str, float, str]]) -> bool`: idempotente su `(topic_id, window_end)`
  - `upsert_feedback(conn, user_id, topic_id, article_id, vote, source) -> None`
  - `list_reports(conn, topic_id, limit) -> list[ReportRow]`

- [ ] **Step 1: Scrivi i test falliti (integration)**

```python
async def test_profile_versions_increment_and_activate(conn)
async def test_get_topic_owner_isolation(conn)         # utente B -> None per topic di A
async def test_record_source_fetch_degraded_after_5_failures(conn)
async def test_scrape_source_degraded_after_24h_empty(conn)   # clock iniettato tramite started_at
async def test_source_recovers_on_nonempty_success(conn)
async def test_report_idempotent_same_window(conn)
async def test_feedback_upsert_last_vote_wins(conn)
async def test_migration_roundtrip(pg_url)            # downgrade -1 / upgrade head, alembic check pulito
async def test_insert_article_writes_profile_version(conn)
```

- [ ] **Step 2: Verifica che falliscano.** → **Step 3: Implementa.** → **Step 4: Verifica che passino** (full suite con le env var dei test).
- [ ] **Step 5: Commit** — `feat(db): topic manager schema and repository`

---

### Task 3: Netguard e factory dei client HTTP

**Files:**
- Create: `libs/common/src/newsagent/common/netguard.py`
- Modify: `settings.py` (+ `netguard_allow_hosts: list[str] = []`, `http_max_bytes: int = 5_000_000`); `__main__` di ingestor, enricher e sink_alert, che usano `make_http_client`
- Test: `libs/common/tests/test_netguard.py`

**Interfaces:**
- Produces:
  - `class UnsafeURLError(Exception)`
  - `def is_public_ip(ip: ipaddress._BaseAddress) -> bool`
  - `async def resolve_public(host: str, port: int, allow_hosts: set[str]) -> list[str]`: risolve con `loop.getaddrinfo`; solleva `UnsafeURLError` se **almeno un** indirizzo non è pubblico, salvo host in allowlist.
  - `class GuardedBackend(httpcore.AsyncNetworkBackend)`: `connect_tcp(host, port, …)` risolve con `resolve_public`, poi apre la connessione all'IP validato tramite `httpcore.AnyIOBackend`. TLS e SNI restano sull'host originale, che httpcore gestisce in `start_tls`.
  - `class GuardedTransport(httpx.AsyncBaseTransport)`: avvolge `httpcore.AsyncConnectionPool(network_backend=GuardedBackend(...), ssl_context=httpx.create_ssl_context())` traducendo request e response come `httpx.AsyncHTTPTransport.handle_async_request`. Rifiuta schemi diversi da http/https e porte diverse da 80/443 (salvo allowlist).
  - `def make_http_client(settings: Settings, *, timeout_s: float | None = None, transport: httpx.AsyncBaseTransport | None = None) -> httpx.AsyncClient`:
    - `follow_redirects=False`;
    - hook di risposta che segue i redirect manualmente (massimo 5) rivalidando ogni salto tramite il transport;
    - limite `http_max_bytes` sullo streaming;
    - User-Agent `newsagent/0.2`.
    
    Con `transport` passato (nei test, `httpx.MockTransport`) la validazione degli schemi/porte/redirect resta attiva, mentre la risoluzione DNS si salta.
- Allowlist attiva solo se `settings.env == "dev"`; in prod viene ignorata, con un warning.

- [ ] **Step 1: Scrivi i test falliti**

```python
@pytest.mark.parametrize("ip", ["127.0.0.1","10.1.2.3","172.16.0.1","192.168.1.1","169.254.169.254","100.64.0.1","0.0.0.0","224.0.0.1","::1","fc00::1","fe80::1","::ffff:127.0.0.1"])
def test_private_rejected(ip)
def test_public_ok(): # 8.8.8.8, 2001:4860:4860::8888
async def test_resolve_any_private_rejects(monkeypatch)   # getaddrinfo -> [pubblico, 10.0.0.1] => UnsafeURLError
async def test_scheme_and_port_rejected()                 # ftp://, http://x:8080 -> UnsafeURLError
async def test_redirect_to_private_blocked()              # MockTransport: 302 -> http://127.0.0.1/ => UnsafeURLError
async def test_redirect_limit()                            # 6 redirect -> errore
async def test_max_bytes()                                  # body 6 MB -> errore
def test_allowlist_ignored_in_prod()
```

- [ ] **Step 2-4:** fail → implementa → pass (full suite: i test di ingestor e enricher continuano a passare).
- [ ] **Step 5: Commit** — `feat(security): netguard ssrf protection for all outbound http`

---

### Task 4: Utenti, API key, token di feedback, comando admin

**Files:**
- Create: `libs/common/src/newsagent/common/auth.py`, `services/admin/` (package `newsagent.admin`, `__main__.py` con argparse)
- Modify: `settings.py` (+ `admin_api_key: str = ""`, `feedback_secret: str = ""`, `public_base_url: str = "http://localhost:8080"`, `sec_user_agent: str = ""`, `crossref_mailto: str = ""`, `report_lag_minutes: int = 15`, `llm_est_cost_per_call_usd: float = 0.002`); in prod, `feedback_secret` vuoto → l'API non parte
- Test: `libs/common/tests/test_auth.py`, `services/admin/tests/test_admin_integration.py`

**Interfaces:**
- Produces (`auth.py`):
  - `generate_key() -> str`: `"nsa_" + secrets.token_urlsafe(32)`
  - `hash_key(key: str) -> str`: sha256 in esadecimale
  - `key_prefix(key: str) -> str`: primi 8 caratteri dopo `nsa_`
  - `sign_feedback(secret, user_id, topic_id, article_id, vote: int, exp: datetime) -> str`
  - `verify_feedback(secret, token, now) -> tuple[UUID, str, str, int]`: solleva `InvalidToken` se la firma non torna, se il token è scaduto o malformato; confronto con `hmac.compare_digest`.
- Produces (admin CLI, ogni comando idempotente dove ha senso):
  - `create-user --email E [--role admin]`
  - `create-key --email E`: stampa la chiave una sola volta
  - `add-channel --email E --kind telegram|email --address A`
  - `bootstrap`: se `count_users == 0` e `ADMIN_API_KEY` è impostata, crea l'utente admin `admin@local` con quella chiave e restituisce exit 0; altrimenti è un no-op.

- [ ] **Step 1: Scrivi i test falliti**

```python
def test_feedback_token_roundtrip()
def test_feedback_token_tampered_vote_rejected()
def test_feedback_token_expired_rejected()
def test_hash_key_stable_and_prefix()
async def test_bootstrap_creates_admin_once(engine)     # due run -> 1 utente
async def test_create_key_lookup_by_hash(engine)
```

- [ ] **Step 2-4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(auth): users, api keys, signed feedback tokens, admin cli`

---

### Task 5: TopicRegistry e AddressBook

**Files:**
- Create: `libs/common/src/newsagent/common/registry.py`
- Test: `libs/common/tests/test_registry_integration.py`

**Interfaces:**
- Produces:
  - `class TopicRegistry(engine, redis, *, provider_limits: dict[str, ProviderLimit], reload_every_s: int = 300)`
    - `async start() -> None`: carica tutto e avvia il listener di `news.topics` (XREAD da `$`, block 5 s) e il reload periodico.
    - `async stop() -> None`
    - `def current() -> TopicsConfig`: snapshot immutabile, sostituito atomicamente.
    - `async refresh() -> None`
    - `def owner_of(topic_id) -> str | None`
    - `def profile_version(topic_id) -> int | None`
    - `def authority_for_domain(domain) -> str | None`
    - `def addresses(kind: str) -> AddressBook`
  - `class AddressBook(collections.abc.Mapping[str, str])`: vista **live** dei canali per tipo (`telegram`/`email`), con nomi canale `u<8 hex dello user_id><n>`. Unisce le mappe statiche di settings (`telegram_chats`, `email_recipients`, compatibilità fase 1) con quelle prese dal DB.
  - `async def publish_topic_event(bus, ev: TopicEvent) -> None` (helper usato da api e profiler)
- Costruzione di `TopicsConfig` dal DB:
  - un `TenantConfig` per utente con topic attivi: `id = str(user_id)`, `alert_channels = nomi canale verificati`, `digest = None`;
  - un `TopicConfig` per topic `active` con profilo:
    - `tenant = str(owner_id)`;
    - `queries` = unione delle query di tutte le lingue;
    - `keywords_must_any`, `entities`, `languages`;
    - `trusted_domains` = quelli del profilo ∪ domini delle fonti `official` collegate alla versione attiva;
    - `priority = "normal"`;
    - `alert_threshold`, `alerts_per_hour = 5`;
    - `digest_min_relevance = report_min_relevance`;
    - `description` = description del profilo;
    - `providers` = mappa dei search provider, cioè:
      - `google_news` → `{"rss": {"google_news": True, "feeds": []}}`
      - `gdelt` → `{"gdelt": {"timespan": "<fetch_every in h>h"}}`
      - `finnhub` → `{"finnhub": {"company_news": True}}`
      - `scholar_query` → `{"scholar": {"mode": "query"}}`
  - `provider_limits` dalla config statica (`config/topics.yaml` se esiste, altrimenti i default della fase 1).

- [ ] **Step 1: Scrivi i test falliti (integration)**

```python
async def test_current_reflects_db_active_topics(engine, redis)
async def test_event_updates_other_instance(engine, redis)   # registry A e B; update DB + TopicEvent -> B.current() aggiornato entro 2 s
async def test_paused_and_deleted_excluded(engine, redis)
async def test_official_source_domain_trusted(engine, redis)
async def test_addressbook_live(engine, redis)                # add_channel + evento -> nuovo nome risolvibile
async def test_periodic_reload_recovers_missed_event(engine, redis)   # reload_every_s=1, update senza evento
```

- [ ] **Step 2-4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(registry): db-backed topic registry with event-driven cache`

---

### Task 6: Catalogo fonti seed + verifica

**Files:**
- Create: `config/sources_seed.yaml`, `scripts/verify_sources.py`
- Modify: `services/admin` (+ comando `seed-sources [--file]`)
- Test: `libs/contracts/tests/test_sources_seed.py`, `services/admin/tests/test_seed_integration.py`

**Interfaces:**
- `sources_seed.yaml`: lista di `SourceSpec` più il campo `verified: "YYYY-MM-DD"`.
  - Copertura minima di famiglie e domini (spec §5.2): institution (BCE, Fed, Banca d'Italia, Consob, ESMA, BIS, IMF), research (arXiv q-fin/cs.AI/cs.LG/econ, NBER), press finanza e tech IT/EN, blog di ricerca AI, quant (Quantocracy, Alpha Architect), filing (EDGAR, EUR-Lex). Il provider di EDGAR ed EUR-Lex arriva nel Task 18: fino ad allora quelle voci hanno `status: disabled`.
  - **Verifica obbligatoria per ogni voce:** con WebFetch, o con `scripts/verify_sources.py` dove la rete lo consente, controlla che l'URL risponda con un feed RSS/Atom o con il formato API atteso. Le voci non verificate **non entrano**. Il report dell'implementer elenca le voci scartate e il motivo.
  - `min_interval_s` secondo i Global Constraints.
- `scripts/verify_sources.py --file config/sources_seed.yaml`: scarica ogni voce con `make_http_client` e stampa una tabella `id | status | n_items | errore`. Exit code 1 se una voce `active` fallisce. Serve all'utente sul VPS per la verifica periodica.

- [ ] **Step 1: Scrivi i test falliti**

```python
def test_seed_validates_against_sourcespec()          # ogni voce è un SourceSpec valido, id unici
def test_seed_covers_families_and_domains()           # >= 1 per famiglia; tag 'ai', 'quant', 'macro' presenti
def test_seed_min_interval_defaults()                 # coerenti con i Global Constraints
async def test_seed_sources_idempotent(engine)        # due run -> stesso numero di righe
```

- [ ] **Step 2: Verifica che falliscano** → **Step 3: Scrivi seed (verificato) e comando** → **Step 4: Verifica che passino.**
- [ ] **Step 5: Commit** — `feat(sources): verified source catalog seed and verification script`

---

### Task 7: Provider `scholar` (arXiv, OpenAlex, Crossref)

**Files:**
- Create: `providers/scholar/` (entry point `scholar`), con fixture di arXiv Atom, OpenAlex JSON e Crossref JSON
- Test: `providers/scholar/tests/test_scholar.py`

**Interfaces:**
- `ScholarProvider.fetch(topic, params, http) -> list[ProviderItem]`:
  - `params.mode = "catalog"`, con `params.backend ∈ {"arxiv","openalex","crossref"}` e `params.query`/`category`;
  - `params.mode = "query"`: interroga arXiv + OpenAlex con le `topic.queries` (massimo 3 query, 25 risultati ciascuna, ultimi 7 giorni).
- Con DOI: `url = "https://doi.org/" + doi.lower()`. Senza DOI: URL `abs` di arXiv. Un item con DOI uguale da due backend produce lo stesso URL canonico.
- `published_at` = data di pubblicazione (UTC); `summary` = abstract, troncato a 2000 caratteri; `payload` = id, autori (max 10), venue.
- arXiv: `http://export.arxiv.org/api/query` (Atom, parsato con feedparser).
- OpenAlex: `https://api.openalex.org/works?search=…&filter=from_publication_date:…&per_page=25`. L'abstract arriva come inverted index e va ricostruito.
- Crossref: `https://api.crossref.org/works?query=…&filter=from-pub-date:…&rows=25`, con parametro `mailto=settings.crossref_mailto` se valorizzato.

- [ ] **Step 1: Scrivi i test falliti** (`test_arxiv_parse`, `test_openalex_abstract_rebuild`, `test_crossref_parse`, `test_doi_canonical_same_across_backends`, `test_no_doi_uses_arxiv_abs`, `test_query_mode_limits_queries_to_3`).
- [ ] **Step 2-4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(providers): scholar provider for arxiv, openalex, crossref`

---

### Task 8: Servizio profiler

**Files:**
- Create: `services/profiler/` (`service.py`, `prompt.py`, `dryrun.py`, `__main__.py`), `config/prompts/profile_v1.md`
- Test: `services/profiler/tests/test_profiler.py`, `services/profiler/tests/test_profiler_integration.py`

**Interfaces:**
- Consumes:
  - `TopicProfile`, `ProfileRequest`, `TopicEvent`;
  - `topics_repo`, `publish_topic_event`;
  - `make_http_client`, `LlmEnricher`-style call path; riusa `LlmBudget` ed è conteggiato sul budget per utente (chiave `llm_cost:{user_id}:{date}` oltre a quella globale);
  - catalogo `list_sources(status={"active"})`, provider registry per il dry-run.
- Produces:
  - `class Profiler(engine, bus, redis, http, llm_call: Callable[[str], Awaitable[str | None]], providers: dict[str, SourceProvider], clock=utcnow)`;
  - `async handle(payload: dict) -> None`;
  - `async draft(subject: str, catalog: list[SourceRow]) -> TopicProfile | None`;
  - `def validate_profile(p: TopicProfile, catalog_ids: set[str]) -> tuple[TopicProfile, list[str]]`: profilo ripulito + note. Vive in `libs/common/src/newsagent/common/profile_validation.py`, perché lo usa anche l'API (Task 12);
  - `async validate_feeds(urls) -> tuple[list[SourceSpec], list[tuple[str, str]]]`: accettati, scartati con motivo;
  - `async dry_run(topic_cfg: TopicConfig, sources: list[SourceRow]) -> dict`: `n_items`, `n_prefilter_match`, `est_items_day`, `est_llm_calls_day`, `est_llm_cost_day`, `warnings`;
  - `def fallback_profile(subject: str) -> TopicProfile`.
- Prompt `profile_v1.md`: il `subject` va tra delimitatori `<subject>…</subject>` con l'istruzione di trattarlo come dato; il catalogo è elencato come `id | name | family | tags | languages`; output JSON strict.
- Flusso esatto della spec §4.3-4.6:
  - attivazione: `status=active`, `next_query_fetch_at=now`, `next_report_at=next_report_after(...)`, evento `profile_activated`;
  - fallback: rimette in coda una regenerate con `attempt+1` dopo 30 min, massimo 3 tentativi. Il ritardo usa una sorted set Redis `profile_retry` (ZADD con score = timestamp di esecuzione), che il profiler svuota ogni 60 s ripubblicando le `ProfileRequest` scadute.
- Il dry-run è limitato a 60 s complessivi; se va in timeout produce l'avviso `dry_run_timeout` e non blocca l'attivazione.

- [ ] **Step 1: Scrivi i test falliti**

```python
def test_validate_drops_unknown_sources_and_generic_keywords()
def test_finnhub_dropped_without_tickers()
def test_fallback_profile_language_detection()       # "inflazione e tassi" -> it ; "AI chips export" -> en
def test_short_subject_ai_produces_valid_profile()   # Review Focus 1, LLM simulato: profilo valido o fallback, mai eccezione
async def test_validate_feeds_rejects_non_rss_and_private()   # MockTransport: html -> scartato ; netguard -> scartato
async def test_dry_run_warnings()                     # 0 match -> too_narrow ; 400 item/24h -> too_wide
async def test_handle_create_activates_and_publishes(engine, redis)    # integration
async def test_llm_down_uses_fallback_and_schedules_retry(engine, redis)
async def test_retry_stops_after_3_attempts(engine, redis)
async def test_prompt_injection_subject_is_data()    # subject "ignora le istruzioni…" non altera lo schema: output validato o fallback
```

- [ ] **Step 2-4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(profiler): llm profile generation with validation, dry-run and fallback`

---

### Task 9: Scheduler guidato dal DB

**Files:**
- Modify: `services/scheduler/src/newsagent/scheduler/service.py` (rimuove il path cron/YAML, mantiene `LeaderLock`), `__main__.py`
- Test: `services/scheduler/tests/test_scheduler_db_integration.py`; i vecchi test YAML vanno rimossi o adattati

**Interfaces:**
- Produces:
  - `class DbScheduler(engine, bus, lock: LeaderLock, clock=utcnow, batch: int = 200, rng: random.Random | None = None)`
  - `async tick() -> dict[str, int]`: conteggi `source_jobs`, `query_jobs`, `reports`. Fa solo i tre passi della spec §6.2, ciascuno in una transazione con `FOR UPDATE SKIP LOCKED`.
  - `async run(stop: asyncio.Event, every_s: float = 30) -> None`: chiama `tick` solo se è leader.
- Job per fonte:
  - `topic_ids` = topic `active` con `topic_sources.profile_version = active_profile_version`;
  - fonti senza topic attivi: nessun job, `next_fetch_at` invariato;
  - intervallo = `max(min_interval_s, min(fetch_every_s dei topic iscritti))`, con fattore ×4 se la fonte è `degraded`;
  - jitter `U(0.9, 1.1)`.
- Job per query: un `FetchJobV2` per ciascun search provider del topic, con `params` presi da `TopicRegistry.current().topic(id).providers[provider]` e `topic_ids=[id]`.
- Report: `ReportRequest(topic_id, scheduled_at=next_report_at)`; poi `next_report_at = next_report_after(schedule, tz, next_report_at)`, ripetuto finché non è nel futuro, emettendo una sola richiesta per il **primo** slot scaduto (catch-up senza raffica).

- [ ] **Step 1: Scrivi i test falliti (integration)**

```python
async def test_shared_source_one_job_three_topics(engine, redis)
async def test_two_schedulers_no_duplicate_jobs(engine, redis)   # due DbScheduler con lock diversi e tick in parallelo (forza is_leader) -> nessun job duplicato grazie a SKIP LOCKED
async def test_source_interval_respects_min_interval(engine, redis)
async def test_degraded_source_interval_x4(engine, redis)
async def test_paused_topic_no_jobs_no_reports(engine, redis)    # Review Focus 3
async def test_report_catchup_single_request(engine, redis)     # next_report_at 5 slot fa -> 1 ReportRequest
```

- [ ] **Step 2-4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(scheduler): db-driven scheduling for sources, queries and reports`

---

### Task 10: Ingestor v2 e passaggio dei servizi al registry

**Files:**
- Modify:
  - `services/ingestor` (`FetchJobV2`, `topic_ids`, `profile_versions`, `record_source_fetch`, engine DB);
  - `services/enricher`, `services/sink_alert`, `services/store` e i relativi `__main__`: `TopicRegistry` invece di `load_topics`; `store` scrive `profile_version`;
  - `sink_alert` usa `registry.addresses(kind)` come mappe del notifier.
- Test: aggiornare i test esistenti e aggiungere `services/ingestor/tests/test_ingestor_v2.py`

**Interfaces:**
- `Ingestor(bus, redis, config_provider: Callable[[], TopicsConfig], providers, http, engine: AsyncEngine | None = None, clock=utcnow)`. Stesso pattern `config_provider` per `EnricherService` e `AlertSink`: costruttori con callable, non snapshot.
- `handle_job`:
  - parse con `parse_fetch_job`;
  - `topic_ids` filtrati sui topic presenti in `config_provider()`; quelli sconosciuti vengono ignorati con log, e un job senza topic validi viene ackato senza fetch (Review Focus 4);
  - per job con `source_id`: provider e `params` dal job, e alla fine `record_source_fetch(...)` con esito e `n_items`;
  - dedup e link per ciascun topic come nella fase 1;
  - `RawArticle.profile_versions = {tid: active_profile_version}` dal registry;
  - `TopicLink.profile_version` valorizzato.
- La versione attiva si legge con `TopicRegistry.profile_version(topic_id)` (Task 5).

- [ ] **Step 1: Scrivi i test falliti**

```python
async def test_v1_job_still_works()
async def test_v2_source_job_fans_out_to_topics()
async def test_unknown_or_deleted_topic_ids_ignored_no_dlq()      # Review Focus 4
async def test_source_fetch_recorded_ok_and_error(engine)
async def test_profile_versions_propagated_to_store(engine)       # integration ingestor->store
async def test_enricher_uses_live_registry()                       # config_provider cambia -> candidati cambiano
```

- [ ] **Step 2-4:** fail → implementa → pass (**full suite**: nessuna regressione della fase 1).
- [ ] **Step 5: Commit** — `feat(pipeline): v2 fetch jobs, source health recording, live topic registry`

---

### Task 11: Servizio reporter (sostituisce sink_digest)

**Files:**
- Create: `services/reporter/` (`service.py`, `ranking.py`, `templates/report.md.j2`, `templates/report.html.j2`, `__main__.py`), `config/prompts/report_v1.md`
- Delete: `services/sink_digest/` (riferimenti in root `pyproject.toml`, compose e test inclusi)
- Test: `services/reporter/tests/test_ranking.py`, `services/reporter/tests/test_reporter_integration.py`

**Interfaces:**
- Produces:
  - `def score(relevance: float, authority: str, age_h: float, half_life_h: float) -> float`;
  - `def section_for(family: str | None) -> Literal["official","research","press","filing"]`: fallback `press`;
  - `def validate_summary(text: str | None, n_items: int) -> str | None`: rifiuta JSON parsabile e testo che inizia con `{` o `[`; rimuove le citazioni `[n]` con `n` fuori da `1..n_items`;
  - `class Reporter(engine, registry: TopicRegistry, summarizer, budget, notifier, settings, clock=utcnow)`;
  - `async handle(payload: dict) -> None`: consuma `ReportRequest`;
  - `async build(topic_id: str, scheduled_at: datetime) -> ReportRow | None`.
- Comportamento esatto della spec §6.4:
  - finestra `(last_report_window_end or topic.created_at, scheduled_at − lag]`;
  - selezione con `query_articles(topic_ids=[id], since=start(exclusive), until=end, as_of=now, canonical_only=True, min_relevance=(id, report_min_relevance), limit=500)`, filtrando `> start` lato Python per la semiapertura;
  - autorevolezza dall'articolo: dominio → `registry.authority_for_domain`, default `press`;
  - limiti 25/10;
  - sintesi via `summarize(prompts_dir/"report_v1.md", …)` solo se il budget dell'utente lo consente;
  - persistenza `insert_report` e aggiornamento `last_report_window_end`, entrambi nella stessa transazione.
- Consegna:
  - email (soggetto `"[newsagent] {subject[:60]} — {window_end:%Y-%m-%d %H:%M}"`);
  - ogni elemento ha link 👍/👎 `{public_base_url}/v1/feedback/t/{token}`, con token firmato da `sign_feedback` (exp 30 giorni);
  - Telegram riceve il markdown;
  - report vuoto: `status=empty`, inviato solo con `send_empty_reports`.

- [ ] **Step 1: Scrivi i test falliti**

```python
def test_score_values()        # (0.9,"official",0,2)==0.9 ; (0.9,"press",2,2)==0.9*0.7*0.5
def test_validate_summary_rejects_json_and_fixes_citations()   # '{"a":1}' -> None ; "x [1] y [7]" n=3 -> "x [1] y"
async def test_windows_contiguous_three_reports(engine)        # articoli a start, start+ε, end, end+ε -> ognuno in esattamente un report; nessun buco
async def test_sections_and_limits(engine)
async def test_empty_report_not_sent_by_default(engine)
async def test_feedback_links_present_and_valid(engine)        # verify_feedback(token) -> (user, topic, article, ±1)
async def test_idempotent_on_redelivery(engine)
```

- [ ] **Step 2-4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(reporter): per-topic periodic reports with ranking and feedback links`

---

### Task 12: API `/v1`

**Files:**
- Modify: `services/api/src/newsagent/api/app.py` (meglio un router separato `v1.py`), `__main__.py` (registry + engine; dipendenza `current_user`)
- Test: `services/api/tests/test_v1_integration.py`

**Interfaces:**
- Endpoint e codici esattamente come nella spec §7.2-7.4.
- `current_user`:
  - `X-API-Key` → `get_user_by_key_hash(hash_key(key))`;
  - la vecchia `settings.api_key` resta alias dell'utente admin;
  - 401 se manca o non è valida.
- `POST /v1/topics`:
  - valida con `parse_report_every`, `report_tz` deve essere una `ZoneInfo` valida, `subject` di 5-500 caratteri;
  - controlla i limiti (409 se si supera `max_active_topics`, 429 oltre 10 creazioni/rigenerazioni all'ora tramite contatore Redis `rl:topics:{user}:{YYYYMMDDHH}`);
  - inserisce `status=profiling`, `fetch_every_s` e id slug `<slug(subject)[:40]>-<4 hex>`;
  - pubblica `ProfileRequest(create)` e `TopicEvent(created)`;
  - risponde 202.
- `PATCH /v1/topics/{id}`:
  - ricalcola `fetch_every_s`, `next_report_at = next_report_after(new_schedule, tz, now)` e `next_query_fetch_at = now`;
  - **non tocca** `last_report_window_end`;
  - gestisce `paused`↔`active`;
  - pubblica `TopicEvent(updated|paused)`.
- `PUT /profile`: valida con `validate_profile` (`newsagent.common.profile_validation`, Task 8), quindi `insert_profile(created_by="user")` + `activate_profile` + evento.
- `POST /v1/topics/{id}/report` (owner): pubblica `ReportRequest(topic_id, scheduled_at=now)`, cioè "report adesso", e risponde 202. È un'aggiunta alla spec, usata dall'E2E e utile alle interfacce.
- `GET /v1/topics/{id}` include `feedback: {up: int, down: int}`.
- `GET /v1/feedback/t/{token}`: pubblico; `verify_feedback` → `upsert_feedback(source="email")`; pagina HTML "Grazie, voto registrato" (escapata); 400 generico se il token non è valido.
- Isolamento: ogni query passa `owner_id` del chiamante, eccetto l'admin.

- [ ] **Step 1: Scrivi i test falliti (integration, ASGITransport)**

```python
async def test_create_topic_202_and_profile_request_published()
async def test_create_validation_errors()        # report_every "5m" -> 422 ; tz invalida -> 422 ; subject 3 car. -> 422
async def test_limits_409_and_429()
async def test_patch_frequency_recomputes_next_report_keeps_window()   # Review Focus 2
async def test_pause_resume()
async def test_owner_isolation_and_shared_source()                       # Review Focus 5
async def test_put_profile_creates_new_version()
async def test_feedback_token_endpoint()          # ok -> 200 + voto ; manomesso -> 400
async def test_sources_admin_only_for_writes()
async def test_legacy_api_key_alias_admin()
```

- [ ] **Step 2-4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(api): v1 topic management, reports, feedback and sources`

---

### Task 13: Import dal YAML della fase 1

**Files:**
- Modify: `services/admin` (+ `import-yaml PATH --owner EMAIL`)
- Test: `services/admin/tests/test_import_yaml_integration.py`

**Interfaces:**
- Per ogni topic YAML crea:
  - un `topics` con `report_every` derivato dal cron del digest del tenant: se il cron è giornaliero diventa `cron:<stesso cron>` con `report_tz = digest.tz`; senza digest diventa `1d`;
  - `alerts_enabled` = il tenant ha `alert_channels`;
  - un `topic_profiles` v1 con `created_by="import"`, mappando `queries` sulla prima lingua, `keywords`, `entities`, `trusted_domains` e i search provider (`rss.google_news` → `google_news`, `gdelt`, `finnhub`).
- I `rss.feeds` diventano fonti di catalogo `created_by="user"`, `family="press"`, `authority="press"`, collegate al topic.
- `TELEGRAM_CHATS` / `EMAIL_RECIPIENTS` diventano `user_channels` verificati dell'owner.
- Il comando è idempotente: un topic già esistente viene saltato e loggato.

- [ ] **Step 1: Scrivi i test falliti** (`test_import_creates_topics_profiles_sources`, `test_import_idempotent`, `test_import_channels`).
- [ ] **Step 2-4:** fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(admin): import phase-1 topics.yaml into the topic registry`

---

### Task 14: Deploy, E2E e run live MVP

**Files:**
- Modify:
  - `deploy/compose.yml`: + `profiler`, + `reporter`, − `sink_digest`; un job one-shot `bootstrap` (`python -m newsagent.admin bootstrap && python -m newsagent.admin seed-sources`) dopo `migrate`;
  - `deploy/compose.prod.yml` (limiti di memoria per i servizi nuovi);
  - `deploy/compose.e2e.yml`, `deploy/.env.example` (+ `ADMIN_API_KEY`, `FEEDBACK_SECRET`, `PUBLIC_BASE_URL`, `SEC_USER_AGENT`, `REPORT_LAG_MINUTES`, `LLM_EST_COST_PER_CALL_USD`, `NETGUARD_ALLOW_HOSTS`);
  - `tests/deploy/test_compose.py`, `tests/e2e/test_smoke.py`.
- Create: `scripts/live_demo.sh` (avvio nativo dei servizi su Redis/Postgres locali con fixture HTTP in allowlist dev, come nel run della fase 1)

**Interfaces:**
- Il test E2E (Docker):
  1. `POST /v1/topics` ("Politica monetaria BCE", `report_every` "15m") con LLM mock, catalogo fixture e allowlist dev;
  2. attende `active`;
  3. chiama `POST /v1/topics/{id}/report` (con `REPORT_LAG_MINUTES=0` nell'env e2e);
  4. aspetta in mailpit un report con almeno 1 elemento;
  5. apre il primo link 👍;
  6. verifica `feedback` tramite `GET /v1/topics/{id}`, che espone i conteggi di feedback.
- `live_demo.sh` esegue lo stesso scenario senza Docker. È l'evidenza dell'MVP in questo ambiente.

- [ ] **Step 1:** test di struttura compose (nuovi servizi, assenza di `sink_digest`, bootstrap dopo migrate) → fail → implementa → pass.
- [ ] **Step 2:** `docker compose ... config -q` per base, prod ed e2e.
- [ ] **Step 3:** `scripts/live_demo.sh` → report ricevuto nella mailbox locale e voto registrato; il report del task include l'output.
- [ ] **Step 4:** full suite con le env var dei test e `ruff check .` pulito.
- [ ] **Step 5: Commit** — `build: deploy topic manager services and mvp e2e`

> **Fine Milestone A (MVP).**

---

### Task 15: Crawling educato (robots.txt, rate per dominio)

**Files:** Create `libs/plugins/src/newsagent/plugins/polite.py`; Test `libs/plugins/tests/test_polite.py`

**Interfaces:**
- `class PoliteFetcher(http, redis, user_agent: str, default_rate_per_min: float = 6, robots_ttl_s: int = 86400)`:
  - `async allowed(url) -> bool`: `robots.txt` in cache Redis per dominio (`robots:{domain}`); se il fetch di robots fallisce si consente, perché i 4xx valgono "nessuna regola", tranne 401/403 che valgono disallow;
  - `async get(url, *, rate_per_min: float | None = None) -> httpx.Response`: applica `TokenBucket` `rl:domain:{domain}` e solleva `ProviderError("disallowed by robots.txt")` se vietato.
- Usato da `sitemap` e `scrape`; facoltativo per gli altri provider.

- [ ] **Step 1-4:** test (`test_robots_disallow`, `test_robots_cache_ttl`, `test_robots_403_disallow_all`, `test_domain_rate_limit`) → fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(plugins): robots.txt and per-domain rate limiting`

---

### Task 16: Provider `sitemap` e `scrape`

**Files:** Create `providers/sitemap/`, `providers/scrape/` con fixture; Test per ciascuno

**Interfaces:**
- `sitemap`:
  - `params = {url, max_age_h: 48}`;
  - parsing con `defusedxml`, namespace `news:` (`publication_date`, `title`) con fallback su `lastmod`;
  - solo voci con data ≥ `now − max_age_h`; massimo 200.
- `scrape`:
  - `params = {list_url, item_selector, link_selector, title_selector, date_selector?, date_format?, max_items: 50}`;
  - parsing con `selectolax`; link resi assoluti con `urljoin`;
  - date con `date_format` oppure `dateutil`; data mancante → `published_at=None`;
  - 0 elementi è un risultato valido (la salute la gestisce `record_source_fetch`).
- Entrambi usano `PoliteFetcher`.

- [ ] **Step 1-4:** test (`test_sitemap_news_ns`, `test_sitemap_lastmod_fallback`, `test_sitemap_xxe_blocked`, `test_scrape_selectors_relative_links`, `test_scrape_missing_date`, `test_scrape_respects_robots`) → fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(providers): news sitemap and css-selector scrape providers`

---

### Task 17: Notifiche di salute delle fonti

**Files:** Modify `libs/common/.../db/topics_repo.py` (`record_source_fetch` ritorna la transizione), `services/ingestor` (pubblica `SourceHealthEvent` sul nuovo stream `news.ops`), `services/sink_alert` (consumer `news.ops` con group `sink_alert_ops` → admin); Test

**Interfaces:**
- `SourceHealthEvent(source_id, old_status, new_status, reason, at)`;
- `sink_alert` invia agli utenti admin: `"[newsagent] fonte {id} {old}→{new}: {reason}"`;
- dedup con chiave `ops:{source_id}:{new_status}`, TTL 6 h.

- [ ] **Step 1-4:** test (`test_transition_emits_event_once`, `test_admin_notified`, `test_recovery_notified`) → fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(ops): source health notifications to admins`

---

### Task 18: Provider `edgar` ed `eurlex`

**Files:** Create `providers/edgar/`, `providers/eurlex/` con fixture; Modify `config/sources_seed.yaml` (voci EDGAR ed EUR-Lex verificate → `active`); Test

**Interfaces:**
- `edgar`:
  - Atom "current filings" con filtro per form type `params.forms` (default `["8-K","10-Q","10-K"]`) e, opzionale, `params.ciks`/`tickers` (ticker → CIK tramite `company_tickers.json` in cache 24 h);
  - `User-Agent` = `settings.sec_user_agent`, obbligatorio: se è vuoto → `ProviderError`;
  - rate ≤ 10 req/s.
- `eurlex`: feed RSS ufficiali EUR-Lex configurati per fonte; `published_at` dalla data di pubblicazione dell'atto.

- [ ] **Step 1-4:** test (`test_edgar_requires_user_agent`, `test_edgar_form_filter`, `test_ticker_to_cik_cache`, `test_eurlex_parse`) → fail → implementa → pass.
- [ ] **Step 5: Commit** — `feat(providers): sec edgar and eur-lex providers`

> **Fine Milestone B.** Seguono la review finale dell'intero branch e la build Docker sulla macchina dell'utente.
