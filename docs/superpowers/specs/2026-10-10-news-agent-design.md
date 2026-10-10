# News Agent — Design Spec

- **Data:** 2026-10-10
- **Autore:** Domenico Mazza
- **Stato:** Draft — in attesa di review
- **Path progetto:** `D:\newscraper`

---

## 1. Obiettivo

Sistema autonomo, production-ready, che **ricerca, normalizza, deduplica e arricchisce news su topic arbitrari** (struttura agnostica: il dominio è solo configurazione) e le distribuisce a più consumer indipendenti.

Gira **identico in locale e su VPS** (Docker Compose, cambia solo `.env`).

### 1.1 Consumer target

| # | Consumer | Fase | Requisito chiave |
|---|---|---|---|
| 1 | Digest leggibile (MD/HTML/email) | 1 | Sintesi per topic, cluster multi-fonte |
| 2 | Alert real-time (Telegram/email) | 1 | Latenza bassa, anti-spam |
| 3 | Feature per trading system (quantcore, Orchestrator IB) | 2 | Point-in-time, deterministico, zero look-ahead |
| 4 | Brief SEO / agency multi-cliente | 3 | Multi-tenant, spunti editoriali |
| 5 | Bridge verso generatori di articoli (WordPress REST, siti stock) | 3 | Idempotenza pubblicazione, stato consegna |

### 1.2 Non-obiettivi (fase 1)

- Nessun agente LLM che decide autonomamente il flusso (l'LLM è confinato all'enrichment e ai sink testuali).
- Nessuna UI web oltre agli endpoint `api` e al digest HTML.
- Nessuna fonte social/search diretta: arrivano via RSSHub o come provider nelle fasi successive.
- Nessuna scalabilità orizzontale multi-nodo (le `replicas` per servizio sono supportate, il cluster no).

### 1.3 Criteri di successo (fase 1)

| Metrica | Target |
|---|---|
| Duplicati esatti nello store | 0 (vincolo PK) |
| Precisione clustering near-dup su golden set | ≥ 0.90 |
| Precision@10 rilevanza per topic su golden set | ≥ 0.70 |
| Latenza `ingested_at → enriched_at` | p95 < 5 min |
| Latenza alert (pubblicazione su feed → notifica) | p95 < intervallo polling + 2 min |
| Costo LLM | ≤ budget giornaliero configurato, mai superato |
| Ingestion durante LLM down | continua (articoli salvati non arricchiti) |
| Avvio da zero | `docker compose up -d` → digest prodotto senza interventi manuali |

---

## 2. Decisioni architetturali

| Decisione | Scelta | Motivazione |
|---|---|---|
| Stile | **Microservizi event-driven** (scelta utente) | Isolamento guasti, scaling per servizio, sink aggiungibili senza toccare il core |
| Bus | **Redis Streams** dietro interfaccia `EventBus` | Consumer group, ACK, pending list, `XAUTOCLAIM`; serve anche per dedup cache, rate limit, lock. NATS JetStream possibile come adapter futuro |
| Store | **PostgreSQL 16** (anche in locale) | Parità dev/prod, concorrenza tra consumer, query point-in-time |
| LLM | **LiteLLM** | Provider agnostico (Claude / OpenAI / Ollama) da config, cost tracking nativo |
| Ingestion fonti generiche | **RSSHub** self-hosted | Trasforma migliaia di siti/social in RSS: riduce i provider da scrivere |
| Estrazione full-text | **trafilatura** | Migliore nei benchmark di estrazione articolo open source |
| Build vs fork | **Build assemblato**; [Horizon](https://github.com/Thysrael/Horizon) (MIT) come riferimento per prompt di scoring, dedup cross-source e template digest | TrendRadar è GPL-3.0 e con fonti prevalentemente cinesi; nessun progetto esistente ha store point-in-time |
| Linguaggio | Python 3.12, monorepo `uv` workspace | Stack dell'utente |

### Stack librerie

Pydantic v2 · redis-py (asyncio) · SQLAlchemy 2 + asyncpg · Alembic · httpx · tenacity · feedparser · trafilatura · litellm · FastAPI + uvicorn · APScheduler · structlog · prometheus-client · pytest · pytest-asyncio · testcontainers · respx.

---

## 3. Architettura

```
                 ┌────────────┐
 topics.yaml ──▶ │ scheduler  │ (leader lock Redis)
                 └─────┬──────┘
                       │ news.jobs
                 ┌─────▼──────┐     ┌──────────┐
                 │  ingestor  │◀───▶│  rsshub  │
                 └─────┬──────┘     └──────────┘
                       │ news.raw            (RSS, GDELT, Finnhub)
                 ┌─────▼──────┐
                 │  enricher  │──── LiteLLM ──▶ Claude / OpenAI / Ollama
                 └──┬──────┬──┘
     news.enriched  │      │ news.alerts
              ┌─────▼──┐ ┌─▼──────────┐
              │ store  │ │ sink-alert │──▶ Telegram / email
              └───┬────┘ └────────────┘
                  │
             ┌────▼─────┐        ┌─────────────┐
             │ postgres │◀───────│ sink-digest │──▶ MD / HTML / email
             └────▲─────┘        └─────────────┘
                  │
              ┌───┴──┐
              │ api  │ FastAPI: query, health, DLQ replay, trigger manuali
              └──────┘
 news.dlq ← messaggi falliti dopo N retry (da qualunque consumer)
```

### 3.1 Stream

| Stream | Producer | Consumer group | Contenuto |
|---|---|---|---|
| `news.jobs` | scheduler, api | `ingestor` | `FetchJob {topic_id, provider, params}` |
| `news.raw` | ingestor | `enricher` | `RawArticle` |
| `news.links` | ingestor | `store` | `TopicLink {article_id, topic_id, linked_at}`: articolo già visto che arriva da un nuovo topic; non viene ripubblicato su `news.raw` (evita una seconda chiamata LLM), `store` inserisce solo la riga in `article_topics` (§8.1) |
| `news.enriched` | enricher | `store` | `EnrichedArticle` (+ RawArticle embedded) |
| `news.alerts` | enricher | `sink-alert` | `AlertCandidate` |
| `news.dlq` | tutti | — (ispezione via api) | `DeadLetter {stream, payload, error, attempts}` |

Ogni stream ha `MAXLEN ~ 100000` (trim approssimato). La verità è in Postgres, il bus è trasporto.

### 3.2 Servizi fase 1

| Servizio | Responsabilità | Scala |
|---|---|---|
| `scheduler` | Legge `topics.yaml`, emette `FetchJob` secondo cron per topic×provider. Lock leader `SET NX PX`. Hot-reload config su SIGHUP | 1 attivo |
| `ingestor` | Esegue i provider plugin, canonicalizza URL, dedup esatta (Redis `SET NX` TTL 7gg), rate limit token-bucket per provider, circuit breaker | N replicas |
| `enricher` | Fetch full-text (trafilatura), lang detect, near-dup clustering, prefiltro keyword, enrichment LLM (entità, rilevanza per topic, sentiment), scoring alert | N replicas |
| `store` | Persistenza idempotente (upsert), scrittura cluster | N replicas |
| `sink-digest` | Job schedulato: query Postgres per finestra temporale e tenant, genera digest con sintesi LLM per cluster | 1 |
| `sink-alert` | Consuma `news.alerts`, applica soglia, solo canonici, rate limit per topic, invia | 1 |
| `api` | FastAPI: `/health`, `/articles` (filtri topic/tenant/periodo/as_of), `/dlq` (list/replay), `/jobs` (trigger manuale), `/metrics` | N replicas |

Infrastruttura: `redis` (AOF everysec), `postgres`, `rsshub`. Profilo compose `observability`: `prometheus`, `grafana`.

### 3.3 Fasi successive (solo servizi/plugin nuovi, core invariato)

- **Fase 2:** `sink-features` — export point-in-time (tabella materializzata + Parquet) per quantcore / Orchestrator IB.
- **Fase 3:** `sink-seo` (brief editoriali per tenant), `sink-publisher` (WordPress REST API, siti stock; stato in `sink_deliveries`).
- **Fase 4:** provider `websearch` (Bright Data / Tavily / SerpAPI), `social` (Reddit API), `agentic` (ricerca esplorativa LLM per nicchie SEO; mai usato come input trading).

---

## 4. Struttura repository

```
newscraper/
  pyproject.toml              # uv workspace root
  libs/
    contracts/                # modelli Pydantic eventi + config; EventBus interface + RedisStreamsBus
    plugins/                  # interfacce SourceProvider, Sink; registry via entry points
    common/                   # logging, metriche, settings, db session, retry helpers
  services/
    scheduler/  ingestor/  enricher/  store/  api/  sink_digest/  sink_alert/
      (ognuno: src/, tests/; nessun Dockerfile per servizio)
  providers/
    rss/  gdelt/  finnhub/    # package plugin, registrati via entry point "newsagent.providers"
  migrations/                 # Alembic
  config/
    topics.yaml
    prompts/                  # prompt enrichment/digest versionati (enrich_v1.md, ...)
  deploy/
    Dockerfile                # unico, multi-stage, per tutti i servizi
    compose.yml
    compose.prod.yml
    .env.example
  tests/
    e2e/
    golden/                   # golden set annotato (~50 articoli)
  docs/superpowers/specs/
```

Un solo `deploy/Dockerfile` (immagine unica Python multi-stage); ogni servizio ha il proprio entrypoint (stessa immagine, comando diverso) per ridurre build e storage.

---

## 5. Configurazione agnostica

Un topic è solo dato; nessun servizio contiene logica di dominio.

```yaml
# config/topics.yaml
defaults:
  languages: [en, it]
  schedule: "*/15 * * * *"
  alert_threshold: 0.85
  alerts_per_hour: 5
  digest_min_relevance: 0.5   # soglia minima di rilevanza per l'inclusione nel digest

# limiti per provider (token-bucket, §10), globali
provider_limits:
  gdelt: { rate_per_min: 30 }
  finnhub: { rate_per_min: 60 }

tenants:
  - id: me
    alert_channels: [telegram:me]
    digest: { cron: "0 7 * * *", tz: Europe/Rome, channels: [email:me] }

topics:
  - id: fed-rates
    tenant: me
    description: "Politica monetaria Fed e tassi USA"   # usato nel prompt di rilevanza
    priority: high                                      # high | normal: usato dal budget LLM (§10)
    trusted_domains: [federalreserve.gov]               # fonti che rendono il topic candidato anche con keyword_score = 0
    queries: ["Federal Reserve", "FOMC", "Powell"]
    keywords_must_any: ["fed", "fomc", "rate", "tassi"]
    entities: [SPY, TLT]
    providers:
      rss:
        feeds:
          - https://www.federalreserve.gov/feeds/press_all.xml
          - http://rsshub:1200/reuters/world/us
      gdelt: { timespan: "1h" }
      finnhub: { category: general }
```

Validazione all'avvio con Pydantic (`TopicsConfig`); errore bloccante se un provider citato non è registrato.

---

## 6. Contratti dati

Tutti gli eventi hanno `schema_version`. Modifiche breaking ⇒ nuova versione + consumer che supportano entrambe durante la migrazione.

```python
class RawArticle(BaseModel):
    schema_version: Literal[1] = 1
    article_id: str            # sha256(canonical_url)[:32]
    topic_ids: list[str]
    provider: str
    source_domain: str
    url: HttpUrl               # canonico
    title: str
    summary: str | None
    published_at: datetime | None   # dichiarato dalla fonte: NON affidabile
    ingested_at: datetime           # UTC, orologio nostro
    provider_payload: dict

class Entity(BaseModel):
    type: Literal["ticker", "org", "person", "place", "other"]
    value: str
    confidence: float          # [0,1]

class EnrichedArticle(BaseModel):
    schema_version: Literal[1] = 1
    raw: RawArticle
    cluster_id: str
    is_canonical: bool
    lang: str | None
    body_text: str | None
    entities: list[Entity]
    relevance: dict[str, float]     # topic_id -> [0,1]
    sentiment: float | None         # [-1,1]
    enrichment_version: str         # "llm=<model>;prompt=<id>" | "none"
    enriched_at: datetime
```

**Canonicalizzazione URL:** schema e host lowercase, rimozione `www.`, fragment, parametri `utm_*`/`fbclid`/`gclid`/`ref`, ordinamento query string, rimozione trailing slash; risoluzione redirect noti (es. Google News) dove il provider lo consente.

---

## 7. Store e regola point-in-time

```sql
articles (
  article_id text primary key,
  url text not null, source_domain text not null, provider text not null,
  title text not null, summary text,
  published_at timestamptz, ingested_at timestamptz not null,
  provider_payload jsonb not null
);                                             -- append-only, mai UPDATE

article_topics (article_id, topic_id, primary key (article_id, topic_id));

clusters (
  cluster_id text, article_id text primary key,
  is_canonical boolean not null, first_seen_at timestamptz not null
);

enrichments (
  article_id text, enrichment_version text,
  enriched_at timestamptz not null,
  lang text, body_text text, entities jsonb, relevance jsonb, sentiment real,
  primary key (article_id, enrichment_version)
);                                             -- versionato, mai UPDATE

sink_deliveries (
  sink text, target_id text, tenant text,
  delivered_at timestamptz, status text, detail jsonb,
  primary key (sink, target_id, tenant)
);
```

Indici: `articles(ingested_at)`, `article_topics(topic_id)`, `enrichments(enriched_at)`, GIN su `enrichments.entities`.

**Regola point-in-time (vincolante per il consumer trading):** una feature valutata al tempo `t` usa esclusivamente righe con `ingested_at ≤ t` **e** `enriched_at ≤ t`, scegliendo una `enrichment_version` fissata per il backtest. `published_at` è solo informativo: usarlo come timestamp di disponibilità introduce look-ahead bias (ritardi di pubblicazione/indicizzazione da minuti a ore su GDELT e RSS). Il re-enrichment con un modello nuovo crea nuove righe e non altera i backtest storici.

L'`api` espone `as_of` su `/articles` per applicare la stessa regola.

---

## 8. Dedup e clustering

1. **Esatta:** `article_id = sha256(canonical_url)`. Prima barriera in `ingestor` (Redis `SET NX` TTL 7 giorni) per non saturare il bus; barriera finale in Postgres (PK + `ON CONFLICT DO NOTHING`). Se lo stesso articolo arriva da un altro topic, l'ingestor non lo ripubblica ma emette solo un `TopicLink` su `news.links`; `store` aggiunge la riga in `article_topics`.
2. **Near-dup** (stessa notizia, fonti diverse): SimHash 64 bit su titolo normalizzato (lowercase, senza punteggiatura/stopword, shingle di 3 token); confronto con gli SimHash delle ultime 48 h (indice in Redis a bande LSH, 4×16 bit); match se distanza di Hamming ≤ 3. Nessuno scarto: si assegna `cluster_id`; `is_canonical = true` solo per il primo ingestito.
   - La soglia 3 è il default iniziale; va tarata sul golden set (target precisione ≥ 0.90).
3. Il trading usa solo i canonici (primo arrivo = segnale); il digest mostra "N fonti" per cluster.

---

## 9. Enrichment

Pipeline nell'`enricher` per ogni `RawArticle`:

1. Fetch full-text con trafilatura (timeout 15 s; fallimento ⇒ `body_text = None`, si prosegue con titolo+summary).
2. Language detection.
3. Clustering near-dup (§8).
4. **Prefiltro deterministico:** `keyword_score` = match di `keywords_must_any`/`queries`/`entities` su titolo+testo. Se 0 per tutti i topic e la fonte non è whitelisted ⇒ niente LLM, `relevance = 0`, `enrichment_version = "none"`.
5. **LLM** (LiteLLM, output JSON validato con Pydantic; prompt versionato in `config/prompts/`): entità, rilevanza per i **topic candidati** (dato `description`), sentiment. Temperatura 0. Topic candidati = {topic con `keyword_score > 0`} ∪ {topic con `source_domain` in `trusted_domains`}; agli altri topic la rilevanza è 0.
6. Se `max(relevance) ≥ alert_threshold` e `is_canonical` ⇒ pubblica `AlertCandidate`.

---

## 10. Affidabilità

Semantica **at-least-once**; tutti i consumer sono idempotenti.

| Rischio | Contromisura |
|---|---|
| Doppia elaborazione | Upsert su chiavi naturali; i sink verificano `sink_deliveries` prima di inviare |
| Crash a metà | Niente `XACK` ⇒ pending; reaper ogni 60 s fa `XAUTOCLAIM` su messaggi idle > 5 min |
| Messaggio avvelenato | Dopo 5 consegne ⇒ `news.dlq` con errore, poi ACK; replay via `api` |
| Provider down / 429 | tenacity: backoff esponenziale + jitter, max 4 tentativi; circuit breaker per provider (5 errori consecutivi ⇒ pausa 10 min); rate limit token-bucket in Redis per provider, valori da config allineati ai limiti documentati del provider |
| LLM down | Timeout 30 s, fallback su modello secondario; se fallisce ⇒ salvataggio con `enrichment_version="none"` + coda di re-enrich. L'ingestion non si blocca mai |
| Costo LLM | Budget giornaliero USD in Redis (da `litellm.completion_cost`); ≥ 80% ⇒ alert operativo; 100% ⇒ LLM solo per articoli con `keyword_score > 0` di topic marcati `priority: high`, altrimenti nessuno |
| Perdita Redis | AOF everysec (≤ ~1 s di eventi); i feed sono re-fetchabili al ciclo successivo; Postgres è la fonte di verità |
| Scheduler duplicato | Lock leader `SET NX PX 30000` con rinnovo |
| Alert spam | Solo canonici; max `alerts_per_hour` per topic; cooldown per cluster |
| Ordine messaggi | Non garantito e non necessario: ogni record porta i propri timestamp |

Shutdown graceful: SIGTERM ⇒ stop lettura, completamento messaggi in volo, ACK, exit.

---

## 11. Test

- **Unit:** canonicalizzazione URL, SimHash/LSH, prefiltro, parsing di ogni provider su fixture registrate (respx; zero rete in CI), validazione config.
- **Contract:** round-trip serializzazione di ogni evento; test che fallisce su modifica breaking senza bump di `schema_version`.
- **Integrazione** (testcontainers Redis + Postgres, LLM finto deterministico):
  - idempotenza: stesso messaggio × 3 ⇒ 1 riga;
  - DLQ dopo 5 fallimenti;
  - point-in-time: query `as_of=t` esclude righe con `enriched_at > t`;
  - LLM down ⇒ articolo salvato con `enrichment_version="none"`;
  - budget esaurito ⇒ nessuna chiamata LLM.
- **E2E smoke:** `docker compose up` con feed fixture servito localmente ⇒ articolo nel digest entro 60 s.
- **Qualità:** golden set (~50 articoli annotati: rilevanza per topic, cluster) come gate per ogni cambio di prompt/modello/soglia SimHash.

---

## 12. Osservabilità

- Log JSON (structlog) con `article_id`, `trace_id` propagato negli eventi, `service`.
- Metriche Prometheus per servizio: articoli/min per provider, errori per provider, stato circuit breaker, lag consumer group, profondità DLQ, latenza `ingested_at→enriched_at` (istogramma), costo LLM giornaliero, tasso dedup esatta e near-dup.
- `/health` (liveness) e `/ready` (Redis + Postgres raggiungibili) per ogni servizio; `healthcheck` Docker + `restart: unless-stopped`.

---

## 13. Deploy

- `deploy/compose.yml` (base, locale) + `deploy/compose.prod.yml` (limiti risorse, volumi persistenti, backup `pg_dump` giornaliero con retention 7 giorni, nessuna porta DB esposta).
- Stessa immagine in locale e su VPS; differenze solo in `.env` (chiavi API, modello LLM, budget, canali).
- Migrazioni Alembic eseguite da un job one-shot `migrate` prima dell'avvio dei servizi (`depends_on: condition: service_completed_successfully`).
- **Ogni modifica al codice richiede rebuild dell'immagine** (`docker compose build && docker compose up -d`): il lavoro non è concluso finché l'immagine non è ricostruita e verificata.
- Stima RAM fase 1: ~1,5–2 GB (RSSHub ~300 MB, Postgres ~300 MB, Redis ~50 MB, 7 servizi Python ~100–150 MB ciascuno) ⇒ VPS minimo 2 GB, consigliato 4 GB.
- Segreti: solo via `.env` (mai in repo); `.env.example` documentato.

---

## 14. Rischi

| Rischio | Impatto | Mitigazione |
|---|---|---|
| Complessità operativa microservizi | Debug più lento | Monorepo, immagine unica, trace_id, profilo observability |
| Qualità/varianza rilevanza LLM | Digest rumoroso, alert falsi | Prefiltro deterministico, temperatura 0, golden set come gate |
| Rotture RSSHub su siti target | Fonti silenziose | Metrica articoli/min per feed + alert su feed a zero per > 24 h |
| ToS delle fonti | Rischio legale per uso commerciale (agency) | Uso di feed/API ufficiali; full-text solo per elaborazione interna, nel digest solo estratti + link |
| `published_at` inaffidabile | Look-ahead nei backtest | Regola point-in-time su `ingested_at`/`enriched_at` (§7) |

---

## 15. Decisioni rimandate (fuori fase 1, non bloccanti)

- Provider news finanziario a pagamento definitivo (Finnhub free tier in fase 1).
- Formato export feature (fase 2): tabella materializzata vs Parquet partizionato per data.
- Schema brief SEO e mappatura verso WordPress (fase 3).
