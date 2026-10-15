# Topic Manager — Design Spec

- **Data:** 2026-10-11
- **Autore:** Domenico Mazza
- **Stato:** Draft — in attesa di review
- **Dipende da:** `2026-10-10-news-agent-design.md` (fase 1, branch `feat/phase1`)
- **Branch:** `feat/topic-manager`

---

## 1. Obiettivo

Trasformare il news agent da sistema configurato a file (`topics.yaml`) a **servizio specialistico configurabile dall'utente**: l'utente fornisce un **argomento in testo libero** e una **frequenza di report**; il sistema genera automaticamente un profilo di ricerca specializzato (query, keyword, entità, fonti), lo attiva subito, raccoglie in continuo e consegna alla frequenza scelta un **report con le sole novità**, includendo **fonti ufficiali** (istituzioni, paper, testate, filing/normativa).

### 1.1 Requisiti dichiarati dall'utente

| # | Requisito |
|---|---|
| R1 | Input = argomento libero + frequenza; attivazione **immediata** |
| R2 | Frequenza = frequenza del **report periodico** con le sole novità del periodo; la raccolta gira in continuo |
| R3 | Auto-tuning del profilo nel tempo (sottoprogetto successivo, vedi §12) |
| R4 | Interfacce: bot Telegram, pannello web, chat con Claude (MCP) — sottoprogetti successivi, client della stessa API |
| R5 | Utente singolo operativo, **predisposto multi-utente** |
| R6 | Fonti ufficiali in prima release: istituzioni finanziarie, paper scientifici, testate giornalistiche, filing e normativa; domini tematici seed: finanza/macro, AI e tecnologia, trading e analisi quantitativa |
| R7 | Production-ready, stesso stack Docker locale/VPS |

### 1.2 Scope di questa spec (core)

Incluso: registro topic su DB, profiler, catalogo fonti, nuovi provider (`scholar`, `sitemap`, `scrape`, `edgar`, `eurlex`), scheduler dinamico, report per topic, raccolta feedback (API + link email firmati), utenti/API key, sicurezza (SSRF, limiti), migrazione da YAML.

Escluso (spec separate, §12): bot Telegram, pannello web, server MCP, auto-tuning, scraping di pagine dinamiche JS (Playwright/Bright Data).

### 1.3 Criteri di successo

| Metrica | Target |
|---|---|
| Creazione topic → profilo attivo | p95 < 90 s (LLM + validazione + dry-run) |
| Creazione topic con LLM non disponibile | mai fallisce (profilo fallback, §4.5) |
| Richieste HTTP per ciclo con N topic che condividono M fonti di catalogo | ≤ M + numero di query job (nessun fetch duplicato della stessa fonte) |
| Rispetto `min_interval` per fonte | 0 violazioni (verificato su `topic_runs`/`source_fetches`) |
| Finestre di report consecutive | contigue: nessun buco, nessuna sovrapposizione (invariante testato) |
| URL verso reti private/metadata | 100% bloccati (suite SSRF) |
| Fonte scraping rotta (0 elementi) | rilevata entro 24 h, stato `degraded` + notifica admin |
| Profilo troppo largo/stretto | avviso esplicito all'utente alla creazione |

---

## 2. Architettura (approccio A approvato)

```
 utente ──(API /v1, poi bot/web/MCP)──▶ api ──▶ Postgres (topics, profiles, sources, reports, feedback, users)
                                         │
                                         └─ news.profile_requests ─▶ profiler ──(LLM, validazione, dry-run)
                                                                          │
                     news.topics (eventi registro) ◀──────────────────────┘
                              │ broadcast (XREAD, no group)
      ┌───────────────┬───────┴────────┬──────────────┬──────────────┐
  scheduler        ingestor         enricher       sink_alert     reporter (ex sink_digest)
      │ SELECT … FOR UPDATE SKIP LOCKED su topics/sources scaduti
      └─ news.jobs (FetchJob v2: per fonte di catalogo o per query) ─▶ ingestor ─▶ … pipeline fase 1 invariata
```

- **Fonte di verità:** Postgres. `topics.yaml` diventa solo seed importabile (§9).
- **`TopicRegistry`** (libs/common) sostituisce `load_topics` in tutti i servizi: cache in memoria dei topic attivi + profilo attivo, aggiornata dagli eventi `news.topics` (lettura broadcast con `XREAD` dall'ultimo id visto, nessun consumer group: ogni replica riceve tutto) e riallineata con reload completo ogni 5 min. Espone gli stessi oggetti `TopicConfig` usati oggi, quindi la logica di ingestor/enricher/sink non cambia, cambia solo l'origine.
- **Nuovo servizio `profiler`**: consuma `news.profile_requests` (consumer group `profiler`), genera e valida profili, li salva e attiva.
- **`sink_digest` → `reporter`**: report per topic alla frequenza del topic (§6).
- **`api`**: rotte `/v1` (§7); la creazione topic risponde `202` senza attendere l'LLM.

---

## 3. Modello dati (migrazione `0002`)

```sql
users (
  id uuid primary key, email text unique, display_name text,
  role text not null default 'user',            -- 'admin' | 'user'
  max_active_topics int not null default 20,
  llm_daily_budget_usd numeric not null default 2.0,
  created_at timestamptz not null
);

api_keys (
  id uuid primary key, user_id uuid not null, prefix text not null,   -- primi 8 char, per identificazione
  key_hash text not null unique,                                      -- sha256(key) hex
  created_at timestamptz not null, revoked_at timestamptz
);

user_channels (
  user_id uuid, kind text,                       -- 'telegram' | 'email'
  address text not null, verified boolean not null default false,
  primary key (user_id, kind, address)
);

topics (
  id text primary key,                           -- slug univoco globale: <slug(subject)>-<4 hex>
  owner_id uuid not null,
  subject text not null,                         -- testo originale dell'utente
  status text not null,                          -- 'profiling' | 'active' | 'paused' | 'deleted' | 'error'
  report_every text not null,                    -- '30m'|'2h'|'1d'|'cron:<5 campi>'
  report_tz text not null default 'Europe/Rome',
  send_empty_reports boolean not null default false,
  alerts_enabled boolean not null default false,
  alert_threshold real not null default 0.85,
  report_min_relevance real not null default 0.6,
  active_profile_version int,
  fetch_every_s int not null,                    -- derivato, §6.1
  next_query_fetch_at timestamptz,
  next_report_at timestamptz,
  last_report_window_end timestamptz,
  created_at timestamptz not null, updated_at timestamptz not null
);

topic_profiles (                                 -- immutabile: ogni modifica = nuova versione
  topic_id text, version int,
  profile jsonb not null,                        -- TopicProfile §4.2
  description text not null, rationale text,
  created_by text not null,                      -- 'profiler' | 'fallback' | 'user' | 'tuner' | 'import'
  validation jsonb not null,                     -- esito validazione + dry-run §4.3-4.4
  created_at timestamptz not null,
  primary key (topic_id, version)
);

sources (                                        -- catalogo fonti
  id text primary key,                           -- es. 'ecb-press', 'arxiv-q-fin'
  name text not null, domain text not null,
  family text not null,                          -- 'institution' | 'research' | 'press' | 'filing'
  authority text not null,                       -- 'official' | 'research' | 'press' | 'aggregator'
  access text not null,                          -- 'api' | 'rss' | 'sitemap' | 'scrape'
  provider text not null,                        -- nome plugin
  config jsonb not null,                         -- URL/selettori/parametri del provider
  languages text[] not null, tags text[] not null,
  min_interval_s int not null,
  status text not null default 'active',         -- 'active' | 'degraded' | 'disabled'
  created_by text not null,                      -- 'seed' | 'profiler' | 'user'
  next_fetch_at timestamptz,
  last_success_at timestamptz, last_nonempty_at timestamptz,
  consecutive_failures int not null default 0,
  created_at timestamptz not null
);

topic_sources (topic_id text, source_id text, profile_version int,
               primary key (topic_id, source_id, profile_version));

source_fetches (source_id text, started_at timestamptz, finished_at timestamptz,
                status text, n_items int, error text);            -- audit e health

topic_runs (topic_id text, kind text, started_at timestamptz, finished_at timestamptz,
            status text, stats jsonb);                            -- kind: 'query_fetch' | 'report' | 'profile'

reports (
  id uuid primary key, topic_id text not null, owner_id uuid not null,
  window_start timestamptz not null, window_end timestamptz not null,
  status text not null,                          -- 'pending' | 'sent' | 'empty' | 'failed'
  n_items int not null, summary text, content_md text, content_html text,
  created_at timestamptz not null,
  unique (topic_id, window_end)
);

report_items (report_id uuid, rank int, article_id text, score real, section text,
              primary key (report_id, rank));

feedback (user_id uuid, topic_id text, article_id text, vote smallint not null check (vote in (-1, 1)),
          source text not null,                  -- 'email' | 'api' | 'telegram' | 'web'
          created_at timestamptz not null,
          primary key (user_id, topic_id, article_id));               -- ultimo voto vince (upsert)
```

Modifica a tabella esistente: `article_topics` aggiunge `profile_version int null` (versione del profilo che ha trovato/collegato l'articolo; base per misure A/B dell'auto-tuning).

Indici: `topics(status, next_query_fetch_at)`, `topics(status, next_report_at)`, `sources(status, next_fetch_at)`, `topic_sources(source_id)`, `reports(topic_id, window_end desc)`, `feedback(topic_id)`.

---

## 4. Profiler

### 4.1 Input

`ProfileRequest {topic_id, reason: 'create'|'regenerate', requested_at}` sullo stream `news.profile_requests`. Il profiler legge `subject`, `report_every` e owner dal DB.

### 4.2 Output: `TopicProfile` (Pydantic, `extra="forbid"`)

```python
class TopicProfile(BaseModel):
    description: str                      # 1-2 frasi, usata dal prompt di rilevanza
    languages: list[Literal["it","en"]]   # 1-2
    queries: dict[str, list[str]]         # per lingua, 3-8 ciascuna, 2-80 caratteri
    keywords_must_any: list[str]          # 5-20, min 3 caratteri, non in stoplist generica
    entities: list[str]                   # <= 10; ticker validati ^[A-Z][A-Z0-9.\-]{0,9}$
    domains: list[str]                    # tag tematici, es. ['macro','central-banks','quant','ai']
    source_ids: list[str]                 # <= 15, solo id presenti nel catalogo (status active)
    proposed_feeds: list[HttpUrl]         # <= 5 nuovi feed proposti, validati in 4.3
    search_providers: list[Literal["google_news","gdelt","finnhub","scholar_query"]]
    trusted_domains: list[str]
```

### 4.3 Pipeline

1. **Bozza LLM** (LiteLLM, temperatura 0, timeout 30 s, fallback modello, output JSON validato contro `TopicProfile`). Il prompt include: `subject` delimitato come dato non eseguibile, l'elenco del catalogo filtrato per lingua/tag (id, nome, famiglia, tag) e le regole dei vincoli sopra. Gli `source_ids` non presenti nel catalogo vengono scartati.
2. **Validazione deterministica:** dedup e normalizzazione; rimozione keyword in stoplist generica (it/en) o < 3 caratteri; `finnhub` ammesso solo se `entities` contiene ticker; `scholar_query` ammesso solo se `domains` include un dominio di ricerca.
3. **Validazione fonti proposte:** ogni `proposed_feed` passa il guard SSRF (§8.2) e viene scaricato (timeout 10 s, max 2 MB): accettato solo se è RSS/Atom valido con ≥ 1 voce; se valido viene inserito in `sources` con `created_by='profiler'`, `authority='press'` (mai `official` automaticamente), `status='active'`.
4. **Dry-run (stima volume):** esegue una volta i search provider selezionati e scarica le fonti di catalogo selezionate (rispettando `min_interval`/cache); calcola su finestra 24 h: `n_items`, `n_prefilter_match`, `est_items_day`, `est_llm_calls_day = n_prefilter_match` (riscalato a 24 h), `est_llm_cost_day = est_llm_calls_day × LLM_EST_COST_PER_CALL_USD` (default 0.002). Avvisi: `too_narrow` se `n_prefilter_match == 0`; `too_wide` se `est_items_day > 300`.
5. **Salvataggio e attivazione:** nuova riga `topic_profiles` (versione = max+1, `validation` con esiti/avvisi), `topic_sources`, `topics.active_profile_version`, `status='active'`, `next_query_fetch_at = now`, `next_report_at` calcolato (§6.2); evento `TopicEvent(op='profile_activated')`; `topic_runs(kind='profile')`.

### 4.4 Riepilogo restituito all'utente

Esposto da `GET /v1/topics/{id}` (campo `profile_summary`): query per lingua, fonti selezionate (con famiglia/autorevolezza), fonti proposte accettate/scartate con motivo, `est_items_day`, `est_llm_cost_day`, avvisi.

### 4.5 Fallback senza LLM

Se entrambi i modelli falliscono o il budget LLM dell'utente è esaurito: profilo deterministico `created_by='fallback'` — `queries = {lang: [subject]}`, keyword = token di `subject` non stopword (≥ 3 caratteri), `search_providers=['google_news']`, nessuna fonte di catalogo, lingua `it` se il testo contiene stopword italiane altrimenti `en`. Il topic diventa `active`; una `ProfileRequest(reason='regenerate')` viene rimessa in coda con ritardo di 30 min (max 3 tentativi).

### 4.6 Errori

Errori non transitori (es. owner inesistente) → topic `status='error'` con messaggio in `topic_runs`; le richieste malformate vanno in DLQ come da fase 1.

---

## 5. Catalogo fonti e nuovi provider

### 5.1 Gerarchia di accesso

API ufficiale > RSS/Atom > news sitemap > scraping HTML statico. Lo scraping di pagine dinamiche (JS) è escluso dalla v1.

### 5.2 Seed del catalogo (`config/sources_seed.yaml`, importato all'avvio se assente)

Circa 60-80 fonti, ognuna verificata manualmente in fase di implementazione (URL reale, formato, licenza d'uso). Famiglie e domini minimi:

| Famiglia | Esempi | Accesso tipico |
|---|---|---|
| institution (official) | BCE, Fed, Banca d'Italia, Consob, ESMA, EBA, BIS, IMF, BoE | RSS / API |
| research | arXiv (q-fin, cs.AI, cs.LG, econ), OpenAlex, Crossref, NBER, SSRN (dove disponibile RSS) | API / RSS |
| press | testate IT/EN finanziarie e tech, blog di ricerca AI (Anthropic, OpenAI, DeepMind, Hugging Face), Quantocracy, Alpha Architect | RSS / sitemap |
| filing | SEC EDGAR (8-K, 10-Q, 10-K), EUR-Lex, Gazzetta Ufficiale | API / RSS |

Ogni voce: `id, name, domain, family, authority, access, provider, config, languages, tags, min_interval_s`. Una fonte del seed non verificabile non entra nel seed.

### 5.3 `min_interval_s` di default per accesso/famiglia

| Caso | Default |
|---|---|
| RSS press | 900 (15 min) |
| institution | 1800 (30 min) |
| sitemap | 1800 |
| scrape | 3600 |
| research (arXiv/OpenAlex/Crossref) | 21600 (6 h) |
| filing EDGAR | 1800 |

### 5.4 Nuovi provider (plugin `newsagent.providers`)

- **`scholar`** (arXiv API, OpenAlex, Crossref): due modalità — `catalog` (categoria/feed arXiv, filtro per data) e `query` (ricerca per `queries` del topic). Ogni item con DOI ha URL canonico `https://doi.org/<doi minuscolo>`: la dedup esatta per URL della fase 1 diventa dedup per DOI senza cambi di schema; senza DOI resta l'URL (es. abs arXiv). `published_at` = data di pubblicazione; `summary` = abstract (troncato a 2000 caratteri).
- **`sitemap`**: legge news sitemap (`news:publication_date`, `news:title`), solo voci con data ≥ ultimo fetch − 1 h.
- **`scrape`**: `config = {list_url, item_selector, link_selector, title_selector, date_selector?, date_format?, max_items: 50}`; parsing con `selectolax`; link resi assoluti e passati al guard SSRF; il testo completo è estratto poi dall'enricher (trafilatura) come oggi.
- **`edgar`**: endpoint EDGAR Atom/JSON con `User-Agent` dichiarativo obbligatorio (nome + email da `SEC_USER_AGENT`), rate ≤ 10 req/s come da policy SEC; filtro per form type e CIK/ticker.
- **`eurlex`**: feed RSS/endpoint ufficiali EUR-Lex per atti pubblicati.
- I provider esistenti (`rss`, `gdelt`, `finnhub`) restano; `rss` è anche il provider delle fonti di catalogo RSS.

### 5.5 Regole di crawling (tutti i fetch HTTP)

- `robots.txt` rispettato per `sitemap`/`scrape` (cache 24 h per dominio, `urllib.robotparser`); fonte vietata → `disabled` con motivo.
- Rate limit per dominio: token bucket `rl:domain:{domain}` (default 6 req/min, configurabile per fonte) in aggiunta a quello per provider della fase 1.
- `User-Agent: newsagent/<version> (+contatto)` configurabile; nessun aggiramento di paywall o login.
- Contenuti: per stampa si conservano metadati, estratto e link; testo completo solo per elaborazione interna (vincolo fase 1).

### 5.6 Salute delle fonti

Aggiornata a ogni fetch (`source_fetches`, `last_success_at`, `last_nonempty_at`, `consecutive_failures`):
- `consecutive_failures ≥ 5` → `degraded`;
- `access='scrape'` e `last_nonempty_at` più vecchio di 24 h → `degraded` ("selettori probabilmente rotti");
- transizione verso `degraded` → notifica agli utenti `admin` sul loro canale; una fonte `degraded` continua a essere tentata a intervallo ×4; torna `active` al primo fetch non vuoto riuscito.
- `GET /v1/sources/{id}/health` espone lo stato.

---

## 6. Scheduler dinamico e report

### 6.1 Frequenze

- `report_every`: `^\d+(m|h|d)$` con minimo `15m` e massimo `7d`, oppure `cron:<5 campi>` valutato in `report_tz`.
- `fetch_every_s = clamp(report_period_s / 4, 900, 3600)`; per `cron:` si usa l'intervallo medio tra le prossime 5 occorrenze.
- Il fetch effettivo di una fonte di catalogo avviene a `max(min_interval_s della fonte, min fetch_every_s tra i topic iscritti)`.

### 6.2 Tipi di job e loop dello scheduler (ogni 30 s, leader lock fase 1 mantenuto)

1. **Job per fonte di catalogo:** `SELECT … FROM sources WHERE status IN ('active','degraded') AND next_fetch_at <= now() AND <almeno un topic attivo iscritto> FOR UPDATE SKIP LOCKED LIMIT 200` → `FetchJob v2 {job_id, source_id, provider, params=config, topic_ids=[topic attivi iscritti alla versione attiva], requested_at}`; `next_fetch_at = now + intervallo × U(0.9, 1.1)`.
2. **Job per query:** `SELECT … FROM topics WHERE status='active' AND next_query_fetch_at <= now() FOR UPDATE SKIP LOCKED LIMIT 200` → un `FetchJob v2` per search provider del profilo con `source_id=null`, `topic_ids=[topic]`, `params` derivati da `queries`/lingue; `next_query_fetch_at = now + fetch_every_s × U(0.9, 1.1)`.
3. **Report dovuti:** `topics WHERE status='active' AND next_report_at <= now()` → `ReportRequest {topic_id, window_end}` su nuovo stream `news.report_requests`.

`SKIP LOCKED` rende il loop sicuro anche con più repliche dello scheduler; il leader lock evita lavoro duplicato.

### 6.3 Contratto `FetchJob v2`

`schema_version: Literal[2]`, campi `job_id, provider, source_id: str | None, topic_ids: list[str] (≥1), params: dict, requested_at`. L'ingestor accetta v1 (convertendo `topic_id` in `topic_ids=[topic_id]`) e v2 durante la migrazione. Per ogni item, `RawArticle.topic_ids = topic_ids` del job; la logica `seen:{article_id}` / `TopicLink` della fase 1 si applica per ciascun topic. `article_topics.profile_version` = versione attiva del topic al momento dell'ingestion.

### 6.4 Reporter (sostituisce `sink_digest`)

Consuma `news.report_requests` (group `reporter`). Per il topic:
- **Finestra:** `window_start = last_report_window_end` (o `created_at` del topic per il primo report); `window_end = scheduled_at − REPORT_LAG` (default 15 min, setting `report_lag_minutes`), **non arrotondata**; il report successivo parte esattamente da `window_end` precedente (finestra semiaperta `(start, end]`) → finestre contigue senza buchi né sovrapposizioni.
- **Selezione:** articoli canonici con `ingested_at ∈ (start, end]`, relevance del topic ≥ `report_min_relevance` sull'enrichment visibile a `now()`.
- **Ranking:** `score = relevance × w_auth × 2^(−age_h / half_life_h)` con `w_auth`: official 1.0, research 0.9, press 0.7, aggregator 0.5 (autorevolezza della fonte di catalogo; articoli da search provider = 0.7, oppure quella del catalogo se il dominio vi compare) e `half_life_h = report_period_h`.
- **Sezioni:** Fonti ufficiali / Ricerca / Stampa / Filing e normativa; massimo 25 elementi per report, massimo 10 per sezione.
- **Sintesi LLM** "cosa è cambiato nel periodo" (3-6 frasi) con citazioni `[n]` agli elementi; validazione: il testo non deve essere JSON parsabile e non deve iniziare con `{`/`[`; citazioni `[n]` con n fuori range rimosse; se invalida o budget esaurito → report senza sintesi.
- **Persistenza:** `reports` + `report_items` (idempotenza: `unique(topic_id, window_end)`); `topics.last_report_window_end = window_end`, `next_report_at` = prossima occorrenza.
- **Consegna:** canali verificati dell'owner (`user_channels`); email con HTML + link feedback firmati (§7.3); Telegram testo (i bottoni arrivano con il sottoprogetto bot). Report vuoto: salvato `status='empty'`, inviato solo se `send_empty_reports`.
- **Alert immediati:** invariati (fase 1) ma attivi solo se `topics.alerts_enabled`.

### 6.5 Budget LLM per utente

Chiave `llm_cost:{user_id}:{YYYY-MM-DD}` oltre al budget globale; il profiler, l'enricher (attribuzione al proprietario del topic con priorità più alta tra i candidati) e il reporter controllano entrambi. Esaurito → comportamento fase 1 (solo topic `high`, poi nessuna chiamata) per quell'utente.

---

## 7. API `/v1`

### 7.1 Autenticazione e autorizzazione

- Header `X-API-Key`; lookup per `sha256` in `api_keys` (non revocata) → utente corrente. Ogni query filtra per `owner_id = current_user.id` (admin: tutto).
- Bootstrap: alla migrazione, se `ADMIN_API_KEY` è impostata e non esistono utenti, viene creato l'utente admin con quella chiave; `API_KEY` della fase 1 resta accettata come alias della chiave admin fino a rimozione.
- `ENV=prod` senza utenti né `ADMIN_API_KEY` → l'API non parte (regola fase 1 estesa).

### 7.2 Endpoint

| Metodo e path | Effetto |
|---|---|
| `POST /v1/topics` `{subject (5-500 car.), report_every, report_tz?, alerts_enabled?, send_empty_reports?}` | 202 `{id, status:'profiling'}`; pubblica `ProfileRequest(create)` |
| `GET /v1/topics` / `GET /v1/topics/{id}` | elenco / dettaglio con `profile_summary`, prossimi run, ultimi report |
| `PATCH /v1/topics/{id}` | `report_every`, `report_tz`, `status` (`active`↔`paused`), soglie, flag; ricalcola `fetch_every_s` e prossime scadenze; evento `updated` |
| `PUT /v1/topics/{id}/profile` | profilo manuale (validato come §4.3 passi 2-3) → nuova versione `created_by='user'`, attivata |
| `POST /v1/topics/{id}/regenerate` | `ProfileRequest(regenerate)` |
| `DELETE /v1/topics/{id}` | soft delete (`status='deleted'`), dati storici conservati |
| `GET /v1/topics/{id}/reports`, `GET /v1/reports/{id}` | storico e contenuto report |
| `GET /v1/topics/{id}/articles` | come `/articles` fase 1 con filtro owner |
| `POST /v1/feedback` `{topic_id, article_id, vote}` | upsert voto |
| `GET /v1/feedback/t/{token}` | link email (§7.3): pagina HTML di conferma (argomento + voto) con form "Conferma voto"; non registra nulla |
| `POST /v1/feedback/t/{token}` | ri-verifica il token e registra il voto (upsert); pagina di ringraziamento |
| `GET/POST /v1/sources`, `PATCH /v1/sources/{id}` | catalogo (POST/PATCH solo admin) |
| `GET /v1/sources/{id}/health` | stato salute |
| `GET/POST/DELETE /v1/me/channels` | canali di consegna dell'utente; i canali aggiunti da un utente non admin restano non verificati (`verification: "pending_admin"`) finché un admin non li verifica |

### 7.3 Link feedback firmati

Token = base64url(`user_id|topic_id|article_id|vote|exp`) + HMAC-SHA256 con `FEEDBACK_SECRET`; scadenza 30 giorni; confronto in tempo costante; token non valido o scaduto → 400 senza dettagli. Il link non richiede API key (è autenticato dalla firma). `GET` = pagina di conferma (nessuna scrittura, così scanner e prefetch dei client email non votano), `POST` = voto; nessun JavaScript, header `Content-Security-Policy: default-src 'none'; form-action 'self'`, `Cache-Control: no-store`, `Referrer-Policy: no-referrer`, `X-Robots-Tag: noindex`; i path `/v1/feedback/t/*` sono oscurati nei log.

### 7.4 Limiti

- Topic attivi per utente ≤ `users.max_active_topics` (default 20) → 409 oltre il limite.
- Creazioni + rigenerazioni ≤ 10/ora per utente (contatore Redis) → 429.
- `subject` e testi di articoli entrano nei prompt solo dentro delimitatori come dati; output LLM sempre validato con schema.

---

## 8. Sicurezza

### 8.1 Superficie

Il sistema scarica URL scelti dall'utente (`proposed_feeds`, profili manuali, fonti admin) o derivati da pagine esterne (link estratti dallo scraping): rischio **SSRF** e abuso di rete.

### 8.2 Guard SSRF (`libs/common/netguard.py`), applicato a ogni fetch di provider, profiler e fulltext

- Solo schemi `http`/`https`, porte 80/443 (configurabile per fonte admin).
- Risoluzione DNS e rifiuto se un qualsiasi indirizzo risolto è loopback, privato (RFC 1918), link-local (incl. `169.254.169.254`), CGNAT `100.64/10`, multicast, riservato, IPv6 ULA/link-local, IPv4-mapped di questi.
- Connessione all'IP verificato (no seconda risoluzione: protezione DNS rebinding) tramite transport httpx personalizzato.
- Redirect seguiti manualmente (max 5) con verifica a ogni salto.
- Limiti: risposta max 5 MB (2 MB nel profiler), timeout totale 15 s.
- In `ENV=dev` una allowlist esplicita (`NETGUARD_ALLOW_HOSTS`) consente host locali per test/e2e.
- Eccezione per i servizi interni del compose (es. rsshub): `NETGUARD_INTERNAL_SERVICES` (coppie esatte `host:porta`, default `rsshub:1200`, valida in ogni ambiente) consente quel solo host:porta anche se privato/non 80-443, ma solo al client delle fonti di catalogo dell'ingestor (`make_http_client(..., allow_internal=True)`), solo sull'URL originale della richiesta (un redirect verso un servizio interno è bloccato, `internal_redirect`) e con il prefisso `/rsshub/` negato (`internal_path`, rotte meta/transform di RSSHub); altre porte o host restano bloccati e i limiti di dimensione/tempo restano.

### 8.3 Segreti

`FEEDBACK_SECRET`, `ADMIN_API_KEY`, `SEC_USER_AGENT` solo via `.env`; API key salvate solo come hash.

---

## 9. Migrazione dalla fase 1

1. Alembic `0002` crea le tabelle (§3) e la colonna `article_topics.profile_version`.
2. Comando `python -m newsagent.admin import-yaml config/topics.yaml --owner <email>`: per ogni topic YAML crea `topics` (`report_every` derivato dal digest cron del tenant, `alerts_enabled=true` se il tenant aveva canali alert) e `topic_profiles` v1 `created_by='import'` mappando i campi esistenti; i feed RSS diventano fonti di catalogo `created_by='user'`.
3. `TELEGRAM_CHATS`/`EMAIL_RECIPIENTS` → `user_channels` dell'owner.
4. `python -m newsagent.admin seed-sources` importa `config/sources_seed.yaml` (idempotente per `id`).
5. I servizi passano a `TopicRegistry`; `load_topics` resta solo per l'import.

---

## 10. Osservabilità

Nuove metriche: `topics_active`, `profiles_created_total{created_by}`, `profiler_duration_seconds`, `source_fetch_total{source_id,status}`, `sources_degraded`, `reports_total{status}`, `report_items`, `feedback_total{vote}`, `netguard_blocked_total{reason}`, `llm_cost_usd_today{user}`. Log con `topic_id`, `source_id`, `report_id` nel contesto.

---

## 11. Test

- **Unit:** parsing/validazione `report_every`; calcolo `fetch_every_s`; validazione `TopicProfile` (vincoli di cardinalità, ticker, source_ids inesistenti scartati); fallback profilo; ranking score; validazione sintesi (JSON rifiutato, citazioni fuori range rimosse); token feedback (firma, scadenza, manomissione); netguard (tutte le classi di IP, IPv6, IPv4-mapped, redirect verso privato, DNS che risolve a privato); provider `scholar` (DOI → URL canonico, dedup), `sitemap`, `scrape` (selettori, link relativi), `edgar` (User-Agent obbligatorio) su fixture.
- **Integrazione (Redis + Postgres reali):** profiler end-to-end con LLM simulato (create → active, evento pubblicato, cache `TopicRegistry` aggiornata in altre istanze); scheduler con 2 istanze concorrenti → ogni fonte/topic schedulato una volta; fonte condivisa da 3 topic → 1 fetch, `topic_ids` di 3; report su 3 finestre consecutive con articoli ai confini → contiguità e assenza di duplicati; health `degraded` dopo 5 fallimenti e su scrape vuoto 24 h; limiti 409/429; isolamento owner (utente B non vede topic di A).
- **E2E (Docker):** `POST /v1/topics` → topic attivo → raccolta da fixture → report via email (mailpit) con link feedback → click link → voto registrato.
- **Qualità profiler (manuale, golden):** 10 argomenti reali (es. "spread BTP-Bund", "regolamentazione AI UE", "momentum cross-asset") → revisione manuale dei profili generati e dei volumi stimati prima del rilascio.

---

## 12. Sottoprogetti successivi (spec separate)

1. **Bot Telegram:** `/segui <argomento> ogni <freq>`, `/lista`, `/pausa`, `/report`, bottoni 👍/👎 nei report, verifica canale.
2. **Server MCP:** tool `create_topic`, `list_topics`, `update_topic`, `get_report`, `feedback` sopra `/v1`.
3. **Pannello web:** form argomento/frequenza, anteprima profilo, gestione topic, storico report, catalogo fonti.
4. **Auto-tuning** (attivo per topic con ≥ 30 voti): proposte di modifica del profilo limitate (≤ 20% query per ciclo), nuova versione in A/B contro la corrente su precision@k dei voti, promozione solo se migliore con significatività, rollback automatico; segnale = feedback utente, mai la rilevanza LLM da sola.
5. **Fonti dinamiche** (Playwright / Bright Data Unlocker) per siti JS o protetti, con costo per richiesta tracciato.

---

## 13. Rischi

| Rischio | Mitigazione |
|---|---|
| Profili LLM rumorosi o troppo larghi | validazione deterministica, dry-run con avvisi, keyword stoplist, catalogo curato al posto di URL inventati |
| Costo LLM che cresce con i topic | budget per utente, stima costo/giorno alla creazione, prefiltro keyword prima dell'LLM |
| Rotture di scraper | gerarchia di accesso (scraping ultima risorsa), health check e notifica |
| SSRF / abuso rete | netguard §8.2 su ogni fetch |
| ToS/copyright | robots.txt, rate limit per dominio, niente paywall, solo estratti nei report |
| Dati obsoleti nel catalogo seed | verifica manuale in implementazione, health automatico |
| Migrazione che rompe la fase 1 | `FetchJob` v1 e v2 coesistenti, import YAML idempotente, test di regressione fase 1 invariati |
