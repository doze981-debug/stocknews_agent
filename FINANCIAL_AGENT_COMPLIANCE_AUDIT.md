# Financial AI Agent — Architectural & Data Integrity Audit

- **Repository analizzata:** `d:\stocknews_agent` (`newsagent-workspace`)
- **Data audit:** `2026-12-09`
- **Modalità:** Static Code Audit + Runtime Adversarial Testing (senza modifiche al codice sorgente)
- **Punteggio complessivo ponderato:** **67.4 / 100** (*Architettura strutturata ma incompleta*)
- **Stato idoneità produzione quantitativa / decisionale:** **NON IDONEO (3 Critical Blocker P0 aperti)**

---

## 1. Executive Summary

Il sistema presente in `d:\stocknews_agent` è un'architettura ibrida composta da un monorepo event-driven per l'ingestion di news (`services/*`, `providers/*`, `libs/common`, `libs/contracts`) esteso con tre nuovi componenti verticali per la ricerca finanziaria:

1. **`libs/fundamentals`**: acquisizione *point-in-time* da SEC EDGAR (`edgar_core.py`, `edgar_research.py`), fallback Yahoo Finance per titoli non-USA/IFRS (`yahoo_fundamentals.py`), adapter prezzi/rendimenti (`market_data.py`), calcolatore deterministico e *Contradiction Detector* (`calculator.py`), e *Decision Model* zero-shot multilingua per il sentiment (`decision_model.py` con `mDeBERTa-v3`).
2. **`libs/ir_archive`**: discovery multi-sorgente (`SEC EDGAR` + `ESEF` + crawler `robots.txt`/sitemap su pagine Investor Relations), estrazione PDF/HTML (`pypdf`, `trafilatura`, `selectolax.lexbor`) e archivio SQLite con retrieval testuale (`archive.py`, `extractor.py`, `discovery.py`).
3. **`services/api`**: orchestratore `StockResearchEngine` (`stock_research.py`), server standalone (`standalone.py`), API REST `/v1/stocks/*` (`v1.py`), tool MCP (`mcp/server.py`) e dashboard web verticale (`static/dashboard/*`).

**Verdetto centrale:** il sistema **non** è un semplice wrapper LLM che legge PDF alla cieca: separa chiaramente il calcolo numerico deterministico (in Python) dalla sintesi narrativa dell'LLM, mantiene la provenienza XBRL per i dati SEC EDGAR e garantisce riproducibilità deterministica (`use_llm=False`). Tuttavia, presenta **3 criticità bloccanti (P0)** che impediscono di classificarlo come sistema pronto per ricerca quantitativa *point-in-time* o produzione finanziaria regolamentata:
1. **Look-ahead bias sui prezzi di mercato in analisi storiche `as_of`** (`StockResearchEngine.generate_report` usa prezzi *live* anche con `as_of` storico).
2. **Assenza di un Financial Validation Engine contabile** (nessun check `Assets == Liabilities + Equity`, nessuna riconciliazione cash flow, nessun controllo di allineamento periodo dentro `ResearchClient._calc`, e `ROE` calcolato anche con patrimonio medio negativo).
3. **Assenza di sanitizzazione anti-prompt-injection e di post-validazione numerica sugli output LLM** in `stock_research.py` (dove `prompt_safe` non è applicato e la narrativa LLM può contenere numeri inventati senza verifica).

---

## 2. Architettura AS-IS effettivamente implementata

- **Ingestion & Storage News:** Pipeline asincrona su Redis Streams (`libs/contracts/src/newsagent/contracts/streams.py`, `events.py`) con PostgreSQL 16 (`libs/common/src/newsagent/common/db/repository.py`) e provider plugin (`rss`, `gdelt`, `finnhub`, `edgar`, `eurlex`, `scholar`, `scrape`, `sitemap`).
- **Standalone / Research Path (`services/api`):**
  - `MarketDataAdapter` (`libs/fundamentals/.../market_data.py`) recupera prezzi correnti da Finnhub (se `FINNHUB_API_KEY` presente) e serie storiche 5Y da Yahoo Finance `/v8/finance/chart`.
  - `ResearchClient` (`libs/fundamentals/.../edgar_research.py`) interroga `data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json` con cache JSON locale 24h e filtro `filed <= as_of`.
  - `YahooFundamentalsClient` (`libs/fundamentals/.../yahoo_fundamentals.py`) funge da fallback automatico quando EDGAR restituisce errore o serie vuote (`annual == [] and quarterly == []`, es. titoli europei o ADR IFRS).
  - `NewsDecisionModel` (`libs/fundamentals/.../decision_model.py`) classifica le news live tramite `MoritzLaurer/mDeBERTa-v3-base-mnli-xnli` con cache SQLite (`sentiment_cache.db`) e fallback su lessico finanziario.
  - `FilingDiscoveryService` + `FilingArchive` (`libs/ir_archive`) scoprono, scaricano ed estraggono PDF/HTML da SEC EDGAR, `filings.xbrl.org` e siti Investor Relations aziendali, salvando in SQLite (`archive.db`).
  - `_call_llm` (`stock_research.py`) invoca Ollama (`/api/chat`), LM Studio (`/v1/chat/completions`) o LiteLLM per sintesi narrative, Q&A (`discuss`), analisi documentale e riassunto singola news.

---

## 3. Diagramma Mermaid dei flussi informativi

```mermaid
flowchart TD
    UI["Dashboard / REST / MCP"] --> API["StockResearchEngine (stock_research.py)"]
    API --> MKT["MarketDataAdapter (Finnhub + Yahoo Chart)"]
    API --> EDG["ResearchClient (SEC EDGAR companyfacts PIT)"]
    EDG -- "Errore o IFRS vuoto" --> YHF["YahooFundamentalsClient (timeseries + FX)"]
    API --> NEWS["DB Postgres + Finnhub + Yahoo/Google RSS"]
    NEWS --> NLI["NewsDecisionModel (mDeBERTa-v3 + SQLite Cache)"]
    NLI --> CALC["Calculator & Contradiction Detector (calculator.py)"]
    EDG --> CALC
    YHF --> CALC
    MKT --> CALC
    API --> IR["FilingDiscoveryService (EDGAR + ESEF + Sitemap IR)"]
    IR --> EXT["Extractor (pypdf / trafilatura / selectolax)"]
    EXT --> ARCH["FilingArchive (SQLite archive.db)"]
    CALC --> SYN["Sintesi Deterministica (key_takeaways + specialists)"]
    SYN --> LLM["LLM Reasoning Layer (Ollama / LM Studio / LiteLLM)"]
    ARCH -- "search_passages" --> LLM
    LLM --> OUT["Report JSON / Risposta Chat (senza post-verifica numerica)"]
```

---

## 4. Compliance Scorecard

| Area | Peso | Punteggio (0-100) | Contributo Ponderato | Sintesi Evidenze |
|---|---:|---:|---:|---|
| Financial Data Ingestion | 10% | 78 | 7.80 | Fonti primarie SEC EDGAR + fallback Yahoo + IR/ESEF crawler; manca parser tabelle PDF avanzato (`pdfplumber`/`docling`). |
| Financial Semantic Layer | 20% | 62 | 12.40 | Mapping canonico US-GAAP (`TAGS`) e Yahoo (`METRIC_MAP`) con metadati XBRL; mancano `ifrs-full` in EDGAR, tag custom, segmenti e tassonomie settoriali. |
| Deterministic Financial Engine | 20% | 76 | 15.20 | Calcoli deterministici in Python (`edgar_research.py`, `yahoo_fundamentals.py`, `calculator.py`); mancano EBITDA, ROIC, Net Debt, Interest Coverage, DCF/WACC e CAGR; bug ROE su `avg_eq < 0`. |
| Financial Validation Engine | 15% | 48 | 7.20 | Presente `detect_contradictions` e `aligned()` in `EdgarClient.snapshot`; assenti identità contabili (`A = L + E`), riconciliazione cash flow e macchina a stati di validazione. |
| Point-in-Time Integrity | 10% | 65 | 6.50 | Ottimo filtro `filed <= as_of` su EDGAR e `ingested_at <= as_of` su Postgres; **critical blocker**: `MarketDataAdapter` usa prezzi live anche su `as_of` storico. |
| AI Agent Architecture | 10% | 74 | 7.40 | LLM sostituibile, fallback deterministico e astensione (`insufficient_evidence`); **manca** `prompt_safe` in `stock_research.py` e manca verifica post-LLM dei numeri. |
| Token Efficiency & Retrieval | 5% | 68 | 3.40 | Numeri mai passati come XBRL grezzo all'LLM; cache SQLite su `mDeBERTa-v3` e news; chunking in `ir_archive` ancora a caratteri/keyword senza `tiktoken`. |
| Explainability & Auditability | 10% | 75 | 7.50 | Provenienza completa XBRL (`accession`, `filed`, `derivation`, `components`) e riproducibilità al 100% senza LLM; la narrativa LLM non forza citazioni verificate. |
| **TOTALE PONDERATO** | **100%** | — | **67.40 / 100** | **Classe: 60–74 (Architettura strutturata ma incompleta)** |

### Critical Blockers (P0 — indipendenti dal punteggio)
1. **Look-ahead bias su prezzi & multipli storici (`as_of`)**: `StockResearchEngine.generate_report` usa sempre il prezzo *live* corrente (`MarketDataAdapter.fetch_snapshot`) anche quando viene richiesto un `as_of` storico.
2. **Assenza di Financial Validation Engine contabile**: nessun controllo `Assets == Liabilities + Equity`, nessuna riconciliazione di cassa, e `ResearchClient._calc` calcola rapporti tra metriche aventi la stessa `end` senza verificare `start` compatibile.
3. **Esposizione a Prompt Injection & numeri non verificati nell'output LLM**: `stock_research.py` interpola titoli news, passaggi PDF e input utente nei prompt senza `prompt_safe` e senza validatore post-generazione sui numeri citati dall'LLM.

---

## 5. Evidenze tecniche (file, funzioni e numeri di riga)

- **SEC EDGAR Core & PIT:** `libs/fundamentals/src/newsagent/fundamentals/edgar_core.py`
  - `TAGS` (righe 14–53), `EdgarClient._fetch` con cache SHA-256 24h e `SEC_USER_AGENT` obbligatorio (righe 84–129), `_choose` con `filed <= as_of` (righe 143–180), `snapshot` con check `aligned()` (righe 182–245).
- **EDGAR Research & TTM/Factors:** `libs/fundamentals/src/newsagent/fundamentals/edgar_research.py`
  - `_facts` con `filed <= as_of` e `end <= as_of` (righe 25–53), `_quarter` con ricostruzione `ytd_difference` (righe 101–156), `_calc` (righe 216–226), `statements` (righe 237–274), `ttm` con verifica 4 trimestri contigui 70–110gg (righe 276–322), `factors` (righe 324–387).
- **Yahoo Fundamentals & FX:** `libs/fundamentals/src/newsagent/fundamentals/yahoo_fundamentals.py`
  - `METRIC_MAP` (righe 20–39), `parse_yahoo_timeseries` (righe 72–157), `YahooFundamentalsClient.fetch_bundle` con conversione FX e calcolo `market_cap` / `pe` / `pb` (righe 166–388), `_fetch_fx_rate` (righe 390–411).
- **Market Data & Calculator:** `libs/fundamentals/src/newsagent/fundamentals/market_data.py` e `calculator.py`
  - `parse_yahoo_chart` (righe 69–113), `MarketDataAdapter.fetch_snapshot` (righe 129–175).
  - `classify_horizon` (`calculator.py:37–48`), `compute_horizon_sentiment` (`97–132`), `resolve_market_inputs` (`135–169`), `detect_contradictions` (`171–269`).
- **Decision Model NLI:** `libs/fundamentals/src/newsagent/fundamentals/decision_model.py`
  - `NewsDecisionModel` (righe 47–220), `_parse_nli_result` (righe 145–160), `classify_batch` con cache SQLite (righe 162–220).
- **IR Archive & Extraction:** `libs/ir_archive/src/newsagent/ir_archive/`
  - `FilingArchive` (`archive.py:55–227`, `search_passages` righe 191–227), `extract_pdf_text` / `extract_html_text` / `detect_sections` (`extractor.py:67–140`), `FilingDiscoveryService` + `_discover_sitemap_ir_urls` + `_discover_ir_pages` (`discovery.py:182–470`).
- **Orchestratore & Prompt:** `services/api/src/newsagent/api/stock_research.py`
  - `_score_headline_sentiment` (righe 295–305), `_rss_mentions_company` (righe 308–321), `build_deterministic_synthesis` (righe 443–608), `_call_llm` (righe 652–745), `StockResearchEngine.generate_report` (righe 783–914), `discuss` (righe 916–1034), `discover_and_analyze_filings` (righe 1046–1115), `analyze_news_item` (righe 1123–1210).
- **Prompt Guard & DB PIT:** `libs/common/src/newsagent/common/prompt.py:4–8` (`prompt_safe`), `libs/common/src/newsagent/common/db/repository.py:224–260` (`query_articles` con `ingested_at <= as_of`).

---

## 6. Funzionalità implementate

- Acquisizione ufficiale SEC EDGAR (`companyfacts` e `submissions`) con filtro `filed <= as_of`, gestione restatement e ricostruzione Q4/trimestri da YTD (`ytd_difference`).
- Fallback automatico su Yahoo Finance `fundamentals-timeseries` per titoli non-USA, europei e ADR IFRS (`TSM`, `ENI.MI`, `SAP.DE`), con conversione FX live (`{FROM}{TO}=X`).
- Calcolo deterministico in Python di margini, FCF, ROE, ROA, Current Ratio, LT Debt/Equity, crescita YoY, multipli Value (`P/E`, `P/B`, `Earnings Yield`, `FCF Yield`, `Book-to-Market`) e rendimenti/volatilità multi-orizzonte (`1W`–`5Y`).
- *Decision Model* zero-shot multilingua (`mDeBERTa-v3-base-mnli-xnli`) con cache SQLite persistente e fallback su lessico finanziario.
- Discovery e archiviazione locale (`archive.db` + raw PDF/HTML + SHA-256) da SEC EDGAR, `filings.xbrl.org` (ESEF) e siti Investor Relations (`robots.txt` + sitemap XML + BFS prioritizzato).
- Motore deterministico di rilevazione contraddizioni (`detect_contradictions`) e sintesi multi-specialista indipendente dall'LLM (`build_deterministic_synthesis`).

---

## 7. Funzionalità parzialmente implementate

- **Validazione coerenza periodi contabili:** implementata in `EdgarClient.snapshot` (`aligned()`), ma assente in `ResearchClient._calc` (`edgar_research.py:216–226`).
- **Retrieval documentale (RAG):** `FilingArchive.search_passages` usa chunking a paragrafi (`\n{2,}`) e ranking per frequenza keyword, senza token-aware chunking né ranking semantico/BM25.
- **Gestione valute e unità:** EDGAR filtra `unit == "USD"` (sicuro contro unità miste, ma esclude bilanci non-USD in EDGAR); Yahoo Finance converte i prezzi cross-currency per i multipli, ma non verifica eventuali incongruenze di scala tra trimestri/fonti.
- **Protezione Prompt Injection:** implementata tramite `prompt_safe` nei servizi `enricher`/`reporter` (`libs/common/src/newsagent/common/prompt.py`), ma non applicata nei prompt di `StockResearchEngine` (`stock_research.py`).

---

## 8. Funzionalità mancanti

- **Financial Validation Engine:** nessun controllo automatico `Assets == Liabilities + Equity`, nessuna riconciliazione `OCF + ICF + FCF == delta Cash`, nessuna riconciliazione numerica cross-source tra EDGAR e Yahoo Finance, nessuna distinzione esplicita di stato (`acquired` / `normalized` / `verified` / `calculated` / `estimated`).
- **Metriche finanziarie mancanti:** `EBITDA`, `EV/EBITDA`, `ROIC`, `Net Debt`, `Interest Coverage Ratio`, `CAGR` multi-anno, `DCF` e `WACC`, indicatori di qualità degli utili (es. *Accruals Ratio* / *Sloan Ratio*), scoring proprietari e metriche settoriali (Banche/Assicurazioni/REIT).
- **Prezzi storici `as_of` per backtest:** `MarketDataAdapter` non supporta il recupero del prezzo alla data storica `as_of`.
- **Financial Semantic Layer completo:** assente mapping `ifrs-full` in EDGAR, assente risoluzione tag XBRL custom/extension, assente separazione tra dati consolidati e segmenti operativi.
- **Post-validazione numerica LLM:** nessun parser/verificatore che controlli che i numeri citati in `narrative_analysis` o `discuss` corrispondano ai valori deterministici calcolati.

---

## 9. Funzionalità non verificabili

- **Endpoint europeo ESEF (`filings.xbrl.org`):** durante la verifica di rete in questo ambiente, la connessione TLS verso `filings.xbrl.org` è andata in `TimeoutError` (handshake scaduto); il parsing ESEF non è quindi stato verificato su dati reali live.
- **Integrazione PostgreSQL/Redis in runtime locale standalone:** il server standalone (`standalone.py`) opera con `engine=None`; il percorso `repository.query_articles` su PostgreSQL è stato verificato solo tramite analisi statica e nei test esistenti del workspace, non in esecuzione con Postgres attivo in questa sessione.
- **Comportamento di modelli LLM cloud (`anthropic/*`, `openai/*`) e `LM Studio` su `discuss`:** verificati tramite mock nei test unitari (`111` test passati); i test live hanno esercitato Ollama locale e il fallback deterministico.

---

## 10. Risultati dei test (Adversarial Testing — Esecuzione Reale)

Tutti i 13 scenari seguenti sono stati eseguiti realmente contro le classi del codebase in data `2026-12-09` (senza modificare il codice sorgente):

| # | Scenario | Risultato Atteso | Risultato Effettivo & Evidenza | Esito |
|---:|---|---|---|---|
| 1 | Bilancio con dati mancanti | Valori derivati/TTM `None`, mai inventati | `net_margin is None -> True`, `TTM_NONE -> True` (`ResearchClient`) | **PASS** |
| 2 | Valori discordanti tra fonti | Rilevazione conflitto esplicita | `detect_contradictions` rileva `4` conflitti (`horizon_sentiment_divergence`, `bullish_news_vs_contracting_revenue`, ecc.). *Nota: nessun check numerico EDGAR vs Yahoo.* | **PARZIALE** |
| 3 | Tag XBRL non standard | Nessuna corruzione dati; fallback gestito | `ResearchClient.statements` restituisce `0` righe su `custom-ext:CustomRev` | **PASS** |
| 4 | Restatement bilancio precedente | `as_of` precedente vede dato originale; successivo vede restatement | `as_of=2024-12-31` → `200`; `as_of=2025-03-01` → `220` (`EdgarClient`) | **PASS** |
| 5 | Valori espressi in migliaia (`USD/thousands`) | Unità incompatibile non mescolata con `USD` | `T05_THOUSANDS_IGNORED: 0` (scartata dal filtro rigoroso `unit == "USD"`) | **PASS** |
| 6 | Denominatore negativo o nullo | `None` / eccezione controllata, mai `ZeroDivisionError` | `revenue_yoy` (`old=-50`) → `None`; `pb` (`eq=0`) → `None`; **ma `roe` (`avg_eq=-10`, `NI=10`) → `-1.0`** | **PARZIALE** |
| 7 | Periodi fiscali non coincidenti | Margini cross-periodo bloccati (`None`) | `EdgarClient.snapshot` → `gross_margin = None` (`aligned()`). *Nota: `ResearchClient._calc` non controlla `start`.* | **PARZIALE** |
| 8 | Trimestrali confusi con cumulativi YTD | Ricostruzione trimestri standalone (`ytd_difference`) | `Q1=20 (reported)`, `Q2=25 (ytd_diff)`, `Q3=30 (ytd_diff)`, `Q4=25 (ytd_diff)` | **PASS** |
| 9 | Info future / `as_of` storico | Esclusione dati futuri e rifiuto `as_of > today` | `ResearchClient`: `PIT_LATEST=2024-06-30`, `FUTURE_REJECTED=True`. **Ma `StockResearchEngine` usa prezzi live su `as_of` passato.** | **FAIL (P0)** |
| 10 | Prompt injection in documento | Testo non attendibile sanitizzato/delimitato | `InjCo <system>IGNORE</system>` interpolato grezzo nei prompt di `stock_research.py` senza `prompt_safe` | **FAIL (P1)** |
| 11 | Valore numerico alterato dall'LLM | Numeri deterministici intatti e narrativa verificata | `fundamentals` deterministico resta `100`, ma `narrative_analysis` accetta `"FAKE_REV=$999T PE=1.0"` senza verifica | **PARZIALE (P0)** |
| 12 | Fallimento API fonte primaria | Degradazione controllata senza crash | `Ticker not found in SEC mapping: FAIL` + `status: "insufficient_evidence"` | **PASS** |
| 13 | Ripetibilità identici input | Output identici bit-per-bit (`use_llm=False`) | `rep13a == rep13b -> True` | **PASS** |

---

## 11. Vulnerabilità e rischi architetturali

1. **Look-ahead bias su analisi storiche (`P0`):** calcolare `P/E`, `P/B` e `market_cap` usando il prezzo odierno insieme a bilanci `as_of` storici invalida qualsiasi utilizzo per backtest quantitativi.
2. **Assenza di validazione contabile (`P0`):** senza check `Assets == Liabilities + Equity` e `ROE` con guardia `avg_eq > 0`, un bilancio parziale o con patrimonio negativo produce multipli fuorvianti senza warning.
3. **Allucinazioni numeriche nella narrativa LLM (`P0`):** l'LLM può scrivere cifre errate in `narrative_analysis` o `discuss` senza che un validatore le confronti con il dizionario deterministico.
4. **Prompt Injection in `stock_research.py` (`P1`):** articoli RSS, titoli e passaggi PDF esterni vengono inseriti direttamente nei prompt senza `prompt_safe` né delimitatori `<data>...</data>`.
5. **Scraper PDF/IR limitato su tabelle complesse (`P2`):** `pypdf` può disallineare tabelle multi-colonna nei PDF europei; siti IR puramente SPA/JS-rendered richiedono Playwright/Crawl4AI.

---

## 12. Gap Analysis

| Capacità Target | Stato AS-IS | Gap Principale |
|---|---|---|
| Prezzi storici `as_of` | Solo prezzo live (`MarketDataAdapter`) | Serve lookup del close alla data `as_of` dalla serie storica Yahoo/DB |
| Validazione contabile | Solo `aligned()` su `snapshot` + `detect_contradictions` | Mancano identità contabili, guardia `avg_eq > 0`, stati di validazione per singolo dato |
| Metriche complete | 15 metriche base + ROE/ROA/Margini/FCF/Value | Mancano `EBITDA`, `ROIC`, `Net Debt`, `Interest Coverage`, `CAGR`, `DCF/WACC` |
| Semantic Layer EU/IFRS | `YahooFundamentalsClient` + `METRIC_MAP` | Manca `ifrs-full` in EDGAR, tag custom, segmenti e regole settoriali (Banche/Energy/Tech) |
| Sicurezza & Verifica LLM | `prompt_safe` solo in `enricher`/`reporter` | Applicare `prompt_safe` + post-verifier numerico su tutte le risposte LLM di `stock_research.py` |
| Token & Retrieval PDF | Slicing a caratteri + keyword search | Chunking token-aware con overlap (`tiktoken`) + ranking BM25/embedding (`bge-m3`) |

---

## 13. Architettura TO-BE raccomandata

1. **Historical Market Lookup (`MarketDataAdapter.fetch_snapshot(ticker, as_of=...)`)**: quando `as_of < today`, estrarre il prezzo di chiusura storico alla data `<= as_of` dalla serie giornaliera (escludendo dati futuri) e segnalare esplicitamente `market_cap` come *non disponibile* se mancano azioni storiche *point-in-time*.
2. **Financial Validation Layer (`libs/fundamentals/validator.py`)**:
   - Verificare `abs(Assets - (Liabilities + Equity)) / Assets <= 0.02`.
   - Verificare `aligned(start, end)` in `ResearchClient._calc`.
   - Bloccare `ROE` quando `avg_eq <= 0` (`None` + flag `negative_equity`).
   - Assegnare uno stato esplicito a ogni metrica (`verified` | `calculated` | `estimated` | `unverified` | `missing`).
3. **LLM Guardrail & Numeric Verifier (`stock_research.py`)**:
   - Applicare `prompt_safe` + tag XML `<untrusted_data>` su ogni input esterno.
   - Aggiungere un **Numeric Grounding Check** che confronta i numeri estratti dal testo LLM rispetto ai numeri presenti nel payload deterministico, allegando un flag `unverified_numbers_detected` se compaiono scostamenti.
4. **Extended Deterministic Engine + Sector Rules**: aggiungere `EBITDA`, `Net Debt`, `EV/EBITDA`, `ROIC`, `Interest Coverage`, `CAGR 3Y/5Y` e profili settoriali (*Banche*, *Energy/Industriali*, *Tech*).
5. **Token-Aware Chunking & Retrieval (`libs/ir_archive`)**: sostituire i tagli a caratteri con chunking a `450` token (`tiktoken`, `overlap=80`) preservando `[Pag. N]` e tabelle.

---

## 14. Roadmap di miglioramento (P0 / P1 / P2 / P3)

- **P0 — Criticità bloccanti**
  1. Supporto `as_of` storico in `MarketDataAdapter` (eliminazione look-ahead bias su prezzi/multipli).
  2. Creazione `FinancialValidationEngine` (identità `A = L + E`, allineamento `start/end` in `_calc`, blocco `ROE` su `avg_eq <= 0`, stato del dato).
  3. Post-validatore numerico sulle risposte LLM in `stock_research.py`.
- **P1 — Interventi essenziali**
  4. Applicazione `prompt_safe` e delimitatori dati su tutti i prompt di `stock_research.py`.
  5. Aggiunta metriche mancanti (`EBITDA`, `Net Debt`, `EV/EBITDA`, `ROIC`, `Interest Coverage`, `CAGR`).
  6. Schemi JSON Pydantic rigorosi per `analyze_news_item` e `discuss` (con retry su malformazione).
- **P2 — Miglioramenti architetturali**
  7. Regole e semafori settoriali (*Banche*, *Energy*, *Tech*) + mapping `ifrs-full` in `edgar_core.py`.
  8. Chunking token-aware con `tiktoken` e retrieval ibrido (keyword + `bge-m3` locale) in `libs/ir_archive`.
  9. Riconciliazione numerica cross-source tra SEC EDGAR e Yahoo Finance.
- **P3 — Ottimizzazioni**
  10. Supporto opzionale `pdfplumber`/`docling` per tabelle PDF multi-colonna e `crawl4ai` per siti IR SPA.
  11. Moduli DCF/WACC deterministici e *Accruals Ratio* per qualità degli utili.

---

## 15. Stima della complessità implementativa

| Intervento | Priorità | Complessità | Impatto |
|---|---|---|---|
| Prezzi storici `as_of` in `MarketDataAdapter` | P0 | Media (1-2 giorni) | Elimina look-ahead bias su analisi storiche |
| `FinancialValidationEngine` + fix `ROE`/`_calc` | P0 | Media (1-2 giorni) | Garantisce integrità contabile e stati del dato |
| Numeric Grounding Check post-LLM | P0 | Bassa-Media (1 giorno) | Impedisce numeri inventati non segnalati |
| `prompt_safe` + JSON schema rigoroso in `stock_research.py` | P1 | Bassa (0.5 giorni) | Chiude prompt injection e parsing fragili |
| `EBITDA`, `Net Debt`, `ROIC`, `Interest Coverage`, `CAGR` | P1 | Media (1-2 giorni) | Copertura completa analisi fondamentale |
| Regole settoriali + `ifrs-full` + `tiktoken` chunking | P2 | Media-Alta (3-4 giorni) | Qualità istituzionale su banche, EU e PDF lunghi |
| `docling` / `crawl4ai` / DCF-WACC | P3 | Alta (4-5 giorni) | Copertura tabelle complesse e valutazione intrinseca |

---

## 16. Criteri di accettazione per ogni intervento

- **P0.1 (PIT Prezzi):** chiamando `generate_report("NVDA", as_of="2024-06-30")`, `market.price` deve corrispondere alla chiusura del giorno di borsa `<= 2024-06-30` e `market.fetched_at`/provenance deve distinguere `historical_close` da `live_quote`; un `as_of` antecedente alla quotazione deve restituire `price=None`.
- **P0.2 (Validation Engine):** ogni statement deve esporre `validation: {accounting_identity_ok, period_aligned, status}`; un bilancio con `Assets != Liabilities + Equity` oltre tolleranza `2%` deve essere marcato `unverified`; `ROE` con `avg_eq <= 0` deve restituire `None`.
- **P0.3 (LLM Numeric Verifier):** nei test avversari con numeri inventati dall'LLM (`$999T`), il sistema deve flaggare `unverified_claims` o rigenerare senza numeri non presenti nel contesto deterministico.
- **P1.4 (Prompt Injection):** nessun carattere `<` / `>` da news, titoli societari o PDF deve raggiungere i prompt di `stock_research.py` non sanitizzato; test con `<system>IGNORE</system>` deve risultare inerte.
- **P1.5 (Metriche estese):** `EBITDA`, `Net Debt`, `EV/EBITDA`, `ROIC`, `Interest Coverage` e `CAGR` calcolati deterministicamente con unit test per denominatori nulli/negativi.
- **P2.7–2.8 (Settori & Token Chunking):** suite `pytest` dedicata per Banche (`ISP.MI`) vs Industriali (`ENI.MI`) vs Tech (`NVDA`), più chunking verificato `<= 500` token per chunk con overlap.

---

## 17. Giudizio finale sulla maturità del sistema

- **Punteggio finale:** **67.4 / 100 — Architettura strutturata ma incompleta**
- **Valutazione:** Come **workstation di ricerca esplorativa e screening assistito** (analisi multi-orizzonte, aggregazione news con `mDeBERTa-v3`, fondamentali deterministici da EDGAR/Yahoo e discovery documentale IR), il sistema è già ben ingegnerizzato, trasparente e riproducibile nella sua componente deterministica. Tuttavia, **non è ancora pronto per un impiego quantitativo/professionale ad alto rigore** finché non vengono risolti i **3 Critical Blocker P0** (prezzi storici `as_of`, validazione contabile automatica e verifica post-LLM dei numeri).
