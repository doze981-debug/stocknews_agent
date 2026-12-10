(() => {
  "use strict";

  const state = {
    articles: [],
    selected: -1,
    apiKey: "",
    loading: false,
    lang: "it",
    topics: [],
    activeTopicId: "",
    translations: new Map(),
    viewOriginal: new Set(),
    sources: [],
    deskHistory: [],
    stockTicker: "",
    stockHistory: [],
    watchlist: [],
    reportsByTicker: {},
    loadingTickers: new Set(),
    chatsByTicker: {},
    statementPeriod: "annual",
    newsHorizonFilter: "all",
    activeView: "stocks",
  };

  const el = {
    feed: document.querySelector("#feed"),
    detail: document.querySelector("#detail"),
    detailPanel: document.querySelector("#detail-panel"),
    feedPanel: document.querySelector(".feed-panel"),
    status: document.querySelector("#status"),
    refresh: document.querySelector("#refresh-button"),
    refreshTime: document.querySelector("#refresh-time"),
    count: document.querySelector("#article-count"),
    key: document.querySelector("#api-key"),
    clearKey: document.querySelector("#clear-key"),
    back: document.querySelector("#back-to-feed"),
    footer: document.querySelector("#footer-status"),
    langSelect: document.querySelector("#lang-select"),
    topicsList: document.querySelector("#topics-list"),
    btnNewTopic: document.querySelector("#btn-new-topic"),
    topicProfileCard: document.querySelector("#topic-profile-card"),
    profileSubject: document.querySelector("#profile-subject"),
    profileStatus: document.querySelector("#profile-status"),
    profileSchedule: document.querySelector("#profile-schedule"),
    btnTogglePause: document.querySelector("#btn-toggle-pause"),
    btnProfileSources: document.querySelector("#btn-profile-sources"),
    profileSourcesDialog: document.querySelector("#profile-sources-dialog"),
    profileSourcesForm: document.querySelector("#profile-sources-form"),
    profileSourcesList: document.querySelector("#profile-sources-list"),
    btnCloseProfileSources: document.querySelector("#btn-close-profile-sources"),
    btnDeskAgent: document.querySelector("#btn-desk-agent"),
    btnDeskAgentGlobal: document.querySelector("#btn-desk-agent-global"),
    btnDeleteTopic: document.querySelector("#btn-delete-topic"),
    deskAgentDialog: document.querySelector("#desk-agent-dialog"),
    deskAgentForm: document.querySelector("#desk-agent-form"),
    deskAgentQuestion: document.querySelector("#desk-agent-question"),
    deskAgentAnswer: document.querySelector("#desk-agent-answer"),
    btnCloseDeskAgent: document.querySelector("#btn-close-desk-agent"),
    agentBarForm: document.querySelector("#agent-bar-form"),
    agentBarInput: document.querySelector("#agent-bar-input"),
    agentBarState: document.querySelector("#agent-state"),
    agentBarResponse: document.querySelector("#agent-bar-response"),
    newTopicDialog: document.querySelector("#new-topic-dialog"),
    newTopicForm: document.querySelector("#new-topic-form"),
    newTopicSubject: document.querySelector("#new-topic-subject"),
    newTopicEvery: document.querySelector("#new-topic-every"),
    newTopicAlerts: document.querySelector("#new-topic-alerts"),
    btnCloseDialog: document.querySelector("#btn-close-dialog"),
    btnCancelTopic: document.querySelector("#btn-cancel-topic"),
    btnSources: document.querySelector("#btn-sources"),
    sourcesCount: document.querySelector("#sources-count"),
    sourcesDialog: document.querySelector("#sources-dialog"),
    btnCloseSources: document.querySelector("#btn-close-sources"),
    newSourceForm: document.querySelector("#new-source-form"),
    newSourceName: document.querySelector("#new-source-name"),
    newSourceUrl: document.querySelector("#new-source-url"),
    newSourceLang: document.querySelector("#new-source-lang"),
    sourcesFilter: document.querySelector("#sources-filter"),
    sourcesTableBody: document.querySelector("#sources-table-body"),
    synthesisCard: document.querySelector("#sources-synthesis-card"),
    btnToggleSynthesis: document.querySelector("#btn-toggle-synthesis"),
    btnRefreshSynthesis: document.querySelector("#btn-refresh-synthesis"),
    synthesisNarrative: document.querySelector("#synthesis-narrative"),
    synthesisSourcesPills: document.querySelector("#synthesis-sources-pills"),
    synthesisHighlightsList: document.querySelector("#synthesis-highlights-list"),
    navTabStocks: document.querySelector("#nav-tab-stocks"),
    navTabFeed: document.querySelector("#nav-tab-feed"),
    viewStocks: document.querySelector("#view-stocks"),
    viewFeed: document.querySelector("#view-feed"),
    wlAddForm: document.querySelector("#watchlist-add-form"),
    wlTickerInput: document.querySelector("#wl-ticker-input"),
    wlSearchResults: document.querySelector("#wl-search-results"),
    wlAsofInput: document.querySelector("#wl-asof-input"),
    wlPills: document.querySelector("#watchlist-pills"),
    btnRefreshAllStocks: document.querySelector("#btn-refresh-all-stocks"),
    stockLlmSelect: document.querySelector("#stock-llm-select"),
    stockLoadingBanner: document.querySelector("#stock-loading-banner"),
    stockHeaderCard: document.querySelector("#stock-header-card"),
    stockContradictionsCard: document.querySelector("#stock-contradictions-card"),
    stockSynthesisCard: document.querySelector("#stock-synthesis-card"),
    stockOverviewNewsCard: document.querySelector("#stock-overview-news-card"),
    stockHorizonCard: document.querySelector("#stock-horizon-card"),
    stockFactorsCard: document.querySelector("#stock-factors-card"),
    stockStatementsCard: document.querySelector("#stock-statements-card"),
    stockNewsCard: document.querySelector("#stock-news-card"),
    stockCompareCard: document.querySelector("#stock-compare-card"),
    filingsDiscoverForm: document.querySelector("#filings-discover-form"),
    irUrlInput: document.querySelector("#ir-url-input"),
    btnDiscoverFilings: document.querySelector("#btn-discover-filings"),
    filingsStatusNotes: document.querySelector("#filings-status-notes"),
    filingsAiReport: document.querySelector("#filings-ai-report"),
    filingsSectionsPreview: document.querySelector("#filings-sections-preview"),
    filingsTableWrap: document.querySelector("#filings-table-wrap"),
    newsPreviewDialog: document.querySelector("#news-preview-dialog"),
    newsModalMeta: document.querySelector("#news-modal-meta"),
    newsModalTitle: document.querySelector("#news-modal-title"),
    newsModalBadges: document.querySelector("#news-modal-badges"),
    newsModalAiBox: document.querySelector("#news-modal-ai-box"),
    newsModalSummary: document.querySelector("#news-modal-summary"),
    newsModalExtLink: document.querySelector("#news-modal-ext-link"),
    btnCloseNewsModal: document.querySelector("#btn-close-news-modal"),
    btnNewsModalDone: document.querySelector("#btn-news-modal-done"),
    btnNewsAskAi: document.querySelector("#btn-news-ask-ai"),
    btnPeriodAnnual: document.querySelector("#btn-period-annual"),
    btnPeriodQuarterly: document.querySelector("#btn-period-quarterly"),
    newsHorizonButtons: document.querySelectorAll("[data-news-horizon]"),
    multichatTabs: document.querySelector("#multichat-tabs"),
    btnClearStockChat: document.querySelector("#btn-clear-stock-chat"),
    stockDiscussForm: document.querySelector("#stock-discuss-form"),
    stockDiscussInput: document.querySelector("#stock-discuss-input"),
    stockExpandScope: document.querySelector("#stock-expand-scope"),
    stockFollowups: document.querySelector("#stock-followups"),
    stockDiscussLog: document.querySelector("#stock-discuss-log"),
  };

  const dateFormat = new Intl.DateTimeFormat("it-IT", { dateStyle: "medium", timeStyle: "short" });

  function text(value, fallback = "—") {
    return value === null || value === undefined || value === "" ? fallback : String(value);
  }

  function relevance(value) {
    const scores = value && typeof value === "object" ? Object.values(value).filter(Number.isFinite) : [value];
    const score = Math.max(...scores);
    return Number.isFinite(score) ? `${Math.round(score * 100)}%` : "—";
  }

  function date(value) {
    const parsed = new Date(value);
    return Number.isNaN(parsed.getTime()) ? text(value) : dateFormat.format(parsed);
  }

  function shortDate(value) {
    const parsed = new Date(value);
    return Number.isNaN(parsed.getTime())
      ? "Data non disponibile"
      : new Intl.DateTimeFormat("it-IT", { hour: "2-digit", minute: "2-digit", day: "2-digit", month: "short" }).format(parsed);
  }

  function node(tag, className, value) {
    const item = document.createElement(tag);
    if (className) item.className = className;
    if (value !== undefined) item.textContent = value;
    return item;
  }

  function setStatus(message, kind = "") {
    el.status.textContent = message;
    el.status.dataset.kind = kind;
    el.footer.textContent = message;
  }

  function empty(container) {
    container.replaceChildren();
  }

  function authHeaders() {
    const headers = { Accept: "application/json" };
    if (state.apiKey) headers["X-API-Key"] = state.apiKey;
    return headers;
  }

  // --- Translation Service ---

  function cacheKey(str, lang) {
    return `${lang}:${str.trim()}`;
  }

  async function translateText(sourceText, targetLang) {
    if (!sourceText || targetLang === "orig") return sourceText;
    const k = cacheKey(sourceText, targetLang);
    if (state.translations.has(k)) return state.translations.get(k);

    try {
      const res = await fetch(`/translate?q=${encodeURIComponent(sourceText)}&target=${encodeURIComponent(targetLang)}`);
      if (res.ok) {
        const data = await res.json();
        const tr = data.translated || sourceText;
        state.translations.set(k, tr);
        return tr;
      }
    } catch {
      // Fallback: keep original text
    }
    return sourceText;
  }

  async function translateBatch(texts, targetLang) {
    if (!texts.length || targetLang === "orig") return texts;
    const needed = [];
    const neededIndices = [];

    texts.forEach((t, i) => {
      const k = cacheKey(t, targetLang);
      if (!state.translations.has(k)) {
        needed.push(t);
        neededIndices.push(i);
      }
    });

    if (needed.length > 0) {
      try {
        const res = await fetch("/translate/batch", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ texts: needed, target: targetLang }),
        });
        if (res.ok) {
          const data = await res.json();
          const trList = data.translated || [];
          trList.forEach((tr, idx) => {
            state.translations.set(cacheKey(needed[idx], targetLang), tr);
          });
        }
      } catch {
        // Fallback to individual
        await Promise.all(needed.map((t) => translateText(t, targetLang)));
      }
    }

    return texts.map((t) => state.translations.get(cacheKey(t, targetLang)) || t);
  }

  function getDisplayTitle(article) {
    const original = article.title || "Titolo non disponibile";
    if (state.lang === "orig" || state.viewOriginal.has(article.article_id)) {
      return { text: original, isTranslated: false };
    }
    const k = cacheKey(original, state.lang);
    if (state.translations.has(k)) {
      const tr = state.translations.get(k);
      return { text: tr, isTranslated: tr.toLowerCase() !== original.toLowerCase() };
    }
    return { text: original, isTranslated: false };
  }

  function getDisplaySummary(article) {
    const original = article.summary || "";
    if (!original || state.lang === "orig" || state.viewOriginal.has(article.article_id)) {
      return { text: original, isTranslated: false };
    }
    const k = cacheKey(original, state.lang);
    if (state.translations.has(k)) {
      const tr = state.translations.get(k);
      return { text: tr, isTranslated: tr.toLowerCase() !== original.toLowerCase() };
    }
    return { text: original, isTranslated: false };
  }

  // --- Rendering Functions ---

  function renderFeed() {
    empty(el.feed);
    if (!state.articles.length) {
      const msg = state.activeTopicId
        ? "Nessuna notizia trovata per l'argomento selezionato."
        : "Non sono ancora presenti articoli nel database. Aggiorna il feed più tardi.";
      renderState(el.feed, "Nessuna notizia disponibile", msg, "○");
      return;
    }

    state.articles.forEach((article, index) => {
      const isSelected = index === state.selected;
      const titleInfo = getDisplayTitle(article);
      const summaryInfo = getDisplaySummary(article);

      const row = node("button", "feed-row");
      row.type = "button";
      row.dataset.index = String(index);
      row.setAttribute("aria-current", isSelected ? "true" : "false");
      row.setAttribute("aria-label", `${text(titleInfo.text)} — ${text(article.source_domain || article.provider)}`);

      const meta = node("div", "feed-meta");
      meta.append(
        node("span", "feed-source", text(article.source_domain || article.provider, "Fonte sconosciuta")),
        document.createElement("br"),
        node("time", "", shortDate(article.published_at || article.ingested_at))
      );

      const content = node("div", "feed-content");
      const titleEl = node("span", "feed-title", text(titleInfo.text, "Titolo non disponibile"));
      if (titleInfo.isTranslated) {
        const badge = node("span", "translation-badge", "TRADOTTO");
        titleEl.append(badge);
      }

      const summaryEl = node("p", "feed-summary", text(summaryInfo.text, "Nessun riepilogo memorizzato."));

      const strip = node("div", "meta-strip");
      strip.append(
        node("span", "", text(article.provider, "provider n/d")),
        node("span", "badge", text(article.lang, "lingua n/d"))
      );
      if (article.relevance !== null && article.relevance !== undefined) {
        strip.append(node("span", "badge hot", `R ${relevance(article.relevance)}`));
      }

      if (titleInfo.isTranslated || summaryInfo.isTranslated || state.viewOriginal.has(article.article_id)) {
        const toggleBtn = node("button", "translation-toggle", state.viewOriginal.has(article.article_id) ? "Vedi traduzione" : "Vedi originale");
        toggleBtn.type = "button";
        toggleBtn.addEventListener("click", (e) => {
          e.stopPropagation();
          if (state.viewOriginal.has(article.article_id)) {
            state.viewOriginal.delete(article.article_id);
          } else {
            state.viewOriginal.add(article.article_id);
          }
          renderFeed();
          if (isSelected) renderDetail(article);
        });
        strip.append(toggleBtn);
      }

      content.append(titleEl, summaryEl, strip);
      row.append(meta, content);
      row.addEventListener("click", () => select(index, true));
      el.feed.append(row);
    });
  }

  function tags(items, label) {
    const section = node("section", "tag-section");
    section.append(node("h3", "tag-title", label));
    const list = node("div", "tags");
    const values = Array.isArray(items) ? items : [];
    if (values.length) {
      values.forEach((item) => list.append(node("span", "tag", text(typeof item === "object" ? JSON.stringify(item) : item))));
    } else {
      list.append(node("span", "tag", "Nessun dato"));
    }
    section.append(list);
    return section;
  }

  function field(label, value) {
    const wrap = node("div", "field");
    wrap.append(node("span", "field-label", label), node("span", "field-value", value));
    return wrap;
  }

  function renderState(container, title, message, glyph = "!") {
    empty(container);
    const wrap = node("div", "state");
    wrap.append(node("span", "state-glyph", glyph), node("h2", "", title), node("p", "", message));
    container.append(wrap);
  }

  function renderDetail(article) {
    empty(el.detail);
    if (!article) {
      renderState(el.detail, "Seleziona una notizia", "Il dettaglio editoriale, la fonte e i segnali di analisi appariranno qui.", "↘");
      return;
    }

    const titleInfo = getDisplayTitle(article);
    const summaryInfo = getDisplaySummary(article);

    const top = node("div", "detail-topline");
    const sourceInfo = node("span", "source-line", `${text(article.source_domain || article.provider, "Fonte sconosciuta")} · ${text(article.provider, "provider n/d")}`);
    const badgeWrap = node("div", "detail-badges");
    badgeWrap.append(node("span", "badge", article.is_canonical ? "canonico" : "non canonico"));

    if (titleInfo.isTranslated || summaryInfo.isTranslated || state.viewOriginal.has(article.article_id)) {
      const toggleBtn = node("button", "button button-subtle", state.viewOriginal.has(article.article_id) ? "🇮🇹 Mostra tradotto" : "🌐 Mostra originale");
      toggleBtn.type = "button";
      toggleBtn.addEventListener("click", () => {
        if (state.viewOriginal.has(article.article_id)) {
          state.viewOriginal.delete(article.article_id);
        } else {
          state.viewOriginal.add(article.article_id);
        }
        renderFeed();
        renderDetail(article);
      });
      badgeWrap.append(toggleBtn);
    }
    top.append(sourceInfo, badgeWrap);

    const title = node("h2", "detail-title", text(titleInfo.text, "Titolo non disponibile"));

    const link = document.createElement("a");
    link.className = "original-link";
    link.href = typeof article.url === "string" && article.url ? article.url : "#";
    link.target = "_blank";
    link.rel = "noopener noreferrer";
    link.textContent = "Apri l'articolo originale ↗";
    if (link.href === `${location.href}#`) {
      link.removeAttribute("href");
      link.setAttribute("aria-disabled", "true");
      link.textContent = "Link originale non disponibile";
    }

    const summary = node("p", "detail-summary", text(summaryInfo.text, "Nessun riepilogo memorizzato per questo articolo."));

    const grid = node("div", "detail-grid");
    grid.append(
      field("Pubblicato", date(article.published_at)),
      field("Acquisito", date(article.ingested_at)),
      field("Lingua", text(article.lang)),
      field("Rilevanza", relevance(article.relevance)),
      field("Sentiment", text(article.sentiment)),
      field("Cluster", text(article.cluster_id))
    );

    const id = node("section", "id-block");
    id.append(node("h3", "tag-title", "Identificativo articolo"));
    const idValue = node("div", "id-value");
    idValue.append(node("code", "", text(article.article_id)));
    const copy = node("button", "copy-button", "Copia");
    copy.type = "button";
    copy.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(text(article.article_id));
        copy.textContent = "Copiato";
        setTimeout(() => { copy.textContent = "Copia"; }, 1500);
      } catch {
        setStatus("Impossibile copiare l'identificativo.", "error");
      }
    });
    idValue.append(copy);
    id.append(idValue);

    el.detail.append(top, title, link, summary, grid, tags(article.entities, "Entità rilevate"), tags(article.topic_ids, "Topic associati"), id);
  }

  function select(index, mobile = false) {
    state.selected = index;
    renderFeed();
    renderDetail(state.articles[index]);
    if (mobile && matchMedia("(max-width: 780px)").matches) {
      el.detailPanel.classList.add("is-open");
      el.feedPanel.classList.add("detail-open");
      el.detailPanel.focus({ preventScroll: true });
    }
  }

  // --- Topic Management & Profiles ---

  async function loadTopics() {
    try {
      const res = await fetch("/v1/topics", { headers: authHeaders() });
      if (res.ok) {
        state.topics = await res.json();
      } else {
        state.topics = [];
      }
    } catch {
      state.topics = [];
    }
    renderTopicPills();
    updateTopicProfileCard();
  }

  function renderTopicPills() {
    empty(el.topicsList);

    // Pill "Tutti gli argomenti"
    const allPill = node("button", "topic-pill", `Tutti gli argomenti`);
    allPill.type = "button";
    allPill.dataset.topicId = "";
    if (state.activeTopicId === "") allPill.classList.add("is-active");
    allPill.addEventListener("click", () => switchTopic(""));
    el.topicsList.append(allPill);

    // Topic-specific pills
    state.topics.forEach((t) => {
      const pill = node("button", "topic-pill", t.subject || t.id);
      pill.type = "button";
      pill.dataset.topicId = t.id;
      if (state.activeTopicId === t.id) pill.classList.add("is-active");
      pill.addEventListener("click", () => switchTopic(t.id));
      el.topicsList.append(pill);
    });
  }

  function updateTopicProfileCard() {
    const active = state.topics.find((t) => t.id === state.activeTopicId);
    if (!active) {
      el.topicProfileCard.hidden = true;
      return;
    }
    el.topicProfileCard.hidden = false;
    el.profileSubject.textContent = active.subject || active.id;
    el.profileStatus.textContent = active.status || "attivo";
    el.profileStatus.className = `badge ${active.status === "paused" ? "hot" : ""}`;
    el.profileSchedule.textContent = active.report_every || "1d";
    el.btnTogglePause.textContent = active.status === "paused" ? "Riprendi topic" : "Metti in pausa";
    const profileReady = Boolean(active.active_profile_version);
    el.btnProfileSources.disabled = !profileReady;
    el.btnDeskAgent.disabled = !profileReady;
    if (!profileReady) setStatus("Profilazione in corso: fonti e chat saranno disponibili appena il profilo è pronto.", "info");
  }

  async function switchTopic(topicId) {
    if (state.activeTopicId === topicId) return;
    state.activeTopicId = topicId;
    renderTopicPills();
    updateTopicProfileCard();
    await loadArticles();
  }

  async function toggleActiveTopicPause() {
    const active = state.topics.find((t) => t.id === state.activeTopicId);
    if (!active) return;
    const nextStatus = active.status === "paused" ? "active" : "paused";
    try {
      const res = await fetch(`/v1/topics/${encodeURIComponent(active.id)}`, {
        method: "PATCH",
        headers: { ...authHeaders(), "Content-Type": "application/json" },
        body: JSON.stringify({ status: nextStatus }),
      });
      if (res.ok) {
        active.status = nextStatus;
        updateTopicProfileCard();
        setStatus(`Stato del topic aggiornato a: ${nextStatus}.`, "success");
      } else {
        setStatus("Impossibile aggiornare lo stato del topic. Verifica la chiave API.", "error");
      }
    } catch (err) {
      setStatus(`Errore: ${err.message}`, "error");
    }
  }

  async function deleteActiveTopic() {
    const active = state.topics.find((t) => t.id === state.activeTopicId);
    if (!active) return;
    if (!confirm(`Eliminare il profilo “${active.subject || active.id}”? L'operazione interrompe le nuove ricerche.`)) return;
    try {
      const res = await fetch(`/v1/topics/${encodeURIComponent(active.id)}`, {
        method: "DELETE", headers: authHeaders(),
      });
      if (!res.ok) throw new Error("delete failed");
      state.activeTopicId = "";
      state.deskHistory = [];
      await loadTopics();
      await loadArticles();
      setStatus("Profilo eliminato. Le nuove ricerche sono state interrotte.", "success");
    } catch {
      setStatus("Impossibile eliminare il profilo. Riprova.", "error");
    }
  }

  async function openProfileSources() {
    if (!state.activeTopicId) return;
    const [catalog, selected] = await Promise.all([
      fetch("/v1/sources", { headers: authHeaders() }),
      fetch(`/v1/topics/${encodeURIComponent(state.activeTopicId)}/sources`, { headers: authHeaders() }),
    ]);
    if (!catalog.ok || !selected.ok) return setStatus("Impossibile caricare le fonti del profilo.", "error");
    const selectedIds = new Set((await selected.json()).source_ids);
    empty(el.profileSourcesList);
    (await catalog.json()).filter((s) => s.status === "active").forEach((source) => {
      const label = node("label", "form-checkbox");
      const input = node("input"); input.type = "checkbox"; input.value = source.id; input.checked = selectedIds.has(source.id);
      label.append(input, node("span", "", `${source.name} · ${source.domain}`));
      el.profileSourcesList.append(label);
    });
    el.profileSourcesDialog.showModal();
  }

  async function saveProfileSources(event) {
    event.preventDefault();
    const source_ids = [...el.profileSourcesList.querySelectorAll("input:checked")].map((input) => input.value);
    const res = await fetch(`/v1/topics/${encodeURIComponent(state.activeTopicId)}/sources`, { method: "PUT", headers: { ...authHeaders(), "Content-Type": "application/json" }, body: JSON.stringify({ source_ids }) });
    if (!res.ok) {
      const error = await res.json().catch(() => ({}));
      return setStatus(error.detail === "profile not ready" ? "Profilazione ancora in corso: riprova tra pochi secondi." : "Impossibile salvare le fonti selezionate.", "error");
    }
    el.profileSourcesDialog.close(); setStatus("Fonti del profilo aggiornate. Nuova ricerca avviata.", "success");
  }

  function appendDeskMessage(role, content, sources = []) {
    const block = node("section", `desk-message desk-message-${role}`);
    block.append(node("strong", "", role === "user" ? "Tu" : "Desk Agent"), node("p", "", content));
    if (sources.length) {
      const list = node("ul", "highlights-list");
      sources.forEach((item) => { const a = node("a", "", item.title); a.href = item.url; a.target = "_blank"; a.rel = "noopener noreferrer"; const li = node("li"); li.append(a, document.createTextNode(` — ${item.source}`)); list.append(li); });
      block.append(list);
    }
    el.deskAgentAnswer.append(block);
    el.deskAgentAnswer.scrollTop = el.deskAgentAnswer.scrollHeight;
  }

  async function askDeskAgent(event) {
    event.preventDefault();
    if (!state.activeTopicId) return;
    const question = el.deskAgentQuestion.value.trim();
    if (!question) return;
    el.deskAgentAnswer.hidden = false; appendDeskMessage("user", question); el.deskAgentQuestion.value = "";
    const history = state.deskHistory.slice(-6);
    const res = await fetch(`/v1/topics/${encodeURIComponent(state.activeTopicId)}/desk`, { method: "POST", headers: { ...authHeaders(), "Content-Type": "application/json" }, body: JSON.stringify({ question, history }) });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) { appendDeskMessage("agent", data.detail || "L'agente non è disponibile."); return; }
    state.deskHistory.push({ role: "utente", content: question }, { role: "agente", content: data.answer });
    appendDeskMessage("agent", data.answer, data.sources || []);
  }

  async function askPersistentAgent(event) {
    event.preventDefault();
    if (!state.activeTopicId) { el.agentBarState.textContent = "Seleziona un argomento"; return; }
    const question = el.agentBarInput.value.trim(); if (!question) return;
    el.agentBarState.textContent = "Sto cercando e ragionando…";
    el.agentBarResponse.textContent = "L'agente sta consultando le notizie disponibili e avviando una ricerca aggiornata…";
    try {
      const res = await fetch(`/v1/topics/${encodeURIComponent(state.activeTopicId)}/desk`, { method: "POST", headers: { ...authHeaders(), "Content-Type": "application/json" }, body: JSON.stringify({ question, history: state.deskHistory.slice(-6) }) });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error(data.detail || "risposta non disponibile");
      state.deskHistory.push({ role: "utente", content: question }, { role: "agente", content: data.answer });
      el.agentBarResponse.textContent = data.llm_available === false
        ? "Il modello locale non ha risposto entro il tempo previsto. La ricerca è stata messa in coda, ma la sintesi non è ancora disponibile."
        : data.answer;
      el.agentBarState.textContent = data.llm_available === false ? "Modello locale non disponibile" : "Pronto · ricerca aggiornata avviata";
      el.agentBarInput.value = "";
    } catch (error) { el.agentBarState.textContent = "Errore"; el.agentBarResponse.textContent = `Non riesco a rispondere: ${error.message}`; }
  }

  async function handleCreateTopic(e) {
    e.preventDefault();
    const subject = el.newTopicSubject.value.trim();
    const reportEvery = el.newTopicEvery.value;
    const alerts = el.newTopicAlerts.checked;

    if (!subject) return;
    setStatus("Creazione dell'argomento in corso…");
    try {
      const res = await fetch("/v1/topics", {
        method: "POST",
        headers: { ...authHeaders(), "Content-Type": "application/json" },
        body: JSON.stringify({
          subject,
          report_every: reportEvery,
          alerts_enabled: alerts,
        }),
      });

      if (res.ok) {
        const created = await res.json();
        el.newTopicDialog.close();
        el.newTopicForm.reset();
        setStatus(`Argomento creato con successo (ID: ${created.id}). Ingestione avviata!`, "success");
        await loadTopics();
        await switchTopic(created.id);
      } else {
        const err = await res.json().catch(() => ({}));
        setStatus(`Errore nella creazione: ${err.detail || res.statusText}`, "error");
      }
    } catch (err) {
      setStatus(`Errore di rete: ${err.message}`, "error");
    }
  }

  // --- Article Loading & Real-time Translation Pipeline ---

  async function loadArticles() {
    if (state.loading) return;
    state.loading = true;
    el.refresh.disabled = true;
    el.refresh.textContent = "Aggiornamento…";
    setStatus("Recupero delle ultime notizie…");
    empty(el.feed);

    const loadingNode = node("div", "state state-loading");
    loadingNode.append(node("span", "spinner"), node("p", "", "Caricamento del feed…"));
    el.feed.append(loadingNode);

    try {
      let url = "/articles?limit=100";
      if (state.activeTopicId) {
        url += `&topic_id=${encodeURIComponent(state.activeTopicId)}`;
      }

      const res = await fetch(url, { headers: authHeaders() });
      if (!res.ok) {
        if (res.status === 401 || res.status === 403) {
          throw new Error("Accesso non autorizzato: chiave API non valida.");
        }
        throw new Error(`Errore del server (${res.status}). Riprova tra poco.`);
      }

      const payload = await res.json();
      const list = Array.isArray(payload) ? payload : (Array.isArray(payload.items) ? payload.items : []);
      state.articles = list;
      state.selected = list.length ? 0 : -1;

      // Render initial feed
      renderFeed();
      renderDetail(list[0]);

      const now = dateFormat.format(new Date());
      el.refreshTime.textContent = `Aggiornato ${now}`;
      if (el.count) el.count.textContent = `${list.length} ${list.length === 1 ? "articolo" : "articoli"}`;

      // Perform real-time translation if requested language is not original
      if (state.lang !== "orig" && list.length > 0) {
        triggerRealtimeTranslation();
      } else {
        const authNotice = state.apiKey ? "✓ Chiave API autenticata. " : "";
        setStatus(
          list.length
            ? `${authNotice}${list.length} notizie caricate.`
            : `${authNotice}Il feed non contiene ancora notizie per questo filtro.`,
          "success"
        );
      }
      loadSynthesis();
    } catch (err) {
      state.articles = [];
      state.selected = -1;
      renderState(el.feed, "Feed non raggiungibile", err.message || "Errore di rete. Controlla la connessione e riprova.", "×");
      renderState(el.detail, "Impossibile caricare il dettaglio", "Correggi l'accesso o riprova ad aggiornare il feed.", "×");
      if (el.count) el.count.textContent = "—";
      setStatus(err.message || "Errore di rete durante il caricamento.", "error");
    } finally {
      state.loading = false;
      el.refresh.disabled = false;
      el.refresh.textContent = "↻ Aggiorna";
    }
  }

  async function triggerRealtimeTranslation() {
    if (state.lang === "orig" || !state.articles.length) return;
    const target = state.lang;
    try {
      setStatus(`Traduzione live in corso in ${target.toUpperCase()}…`, "info");
      const titles = [...new Set(state.articles.map((a) => a.title).filter(Boolean))];
      await translateBatch(titles, target);
      renderFeed();
      if (state.selected >= 0 && state.articles[state.selected]) {
        renderDetail(state.articles[state.selected]);
      }
      const summaries = [...new Set(state.articles.map((a) => a.summary).filter(Boolean))];
      await translateBatch(summaries, target);
      renderFeed();
      if (state.selected >= 0 && state.articles[state.selected]) {
        renderDetail(state.articles[state.selected]);
      }
      const authNotice = state.apiKey ? "✓ Autenticato. " : "";
      setStatus(`${authNotice}✓ Traduzione live completata in ${target.toUpperCase()} (${state.articles.length} notizie).`, "success");
    } catch (err) {
      console.error("Translation error:", err);
      setStatus("Visualizzazione in lingua originale (traduzione automatica non disponibile).", "info");
    }
  }

  // --- Sources Synthesis ---

  async function loadSynthesis() {
    if (!el.synthesisNarrative) return;
    el.synthesisNarrative.textContent = "Analisi e sintesi delle fonti in corso…";
    try {
      let url = `/synthesis?target=${encodeURIComponent(state.lang === "orig" ? "it" : state.lang)}&limit=60`;
      if (state.activeTopicId) {
        url += `&topic_id=${encodeURIComponent(state.activeTopicId)}`;
      }
      const res = await fetch(url);
      if (res.ok) {
        const data = await res.json();
        el.synthesisNarrative.textContent = data.narrative || "Nessuna rassegna disponibile.";

        // Render sources pills
        empty(el.synthesisSourcesPills);
        if (data.sources && data.sources.length) {
          data.sources.forEach((s) => {
            const pill = node("span", "source-pill-item");
            pill.append(
              document.createTextNode(s.name),
              node("span", "source-pill-count", `${s.count} (${s.percent}%)`)
            );
            el.synthesisSourcesPills.append(pill);
          });
        } else {
          el.synthesisSourcesPills.append(node("span", "", "Nessuna fonte"));
        }

        // Render highlights
        empty(el.synthesisHighlightsList);
        if (data.highlights && data.highlights.length) {
          data.highlights.forEach((h) => {
            const li = document.createElement("li");
            li.textContent = h;
            el.synthesisHighlightsList.append(li);
          });
        }
      }
    } catch {
      el.synthesisNarrative.textContent = "Impossibile recuperare la sintesi delle fonti.";
    }
  }

  // --- Source Management ---

  async function loadSources() {
    try {
      const res = await fetch("/v1/sources", { headers: authHeaders() });
      if (res.ok) {
        state.sources = await res.json();
        if (el.sourcesCount) el.sourcesCount.textContent = String(state.sources.length);
      }
    } catch {
      state.sources = [];
    }
    renderSourcesTable();
  }

  function renderSourcesTable(filter = "") {
    if (!el.sourcesTableBody) return;
    empty(el.sourcesTableBody);

    const q = filter.trim().toLowerCase();
    const list = state.sources.filter((s) => {
      if (!q) return true;
      return (
        (s.name && s.name.toLowerCase().includes(q)) ||
        (s.domain && s.domain.toLowerCase().includes(q)) ||
        (s.id && s.id.toLowerCase().includes(q))
      );
    });

    if (!list.length) {
      const tr = document.createElement("tr");
      tr.innerHTML = `<td colspan="6" style="text-align:center; padding:1.5rem; color:var(--muted);">Nessuna fonte trovata${q ? " per questo filtro" : ""}.</td>`;
      el.sourcesTableBody.append(tr);
      return;
    }

    list.forEach((s) => {
      const tr = document.createElement("tr");

      const tdName = node("td", "", text(s.name, s.id));
      const tdDomain = node("td", "feed-meta", text(s.domain));
      const tdProvider = node("td", "", text(s.provider));
      const tdLang = node("td", "", text(Array.isArray(s.languages) ? s.languages.join(", ") : s.languages));

      const tdStatus = node("td");
      const statusBadge = node("span", `badge ${s.status === "active" ? "" : "hot"}`, text(s.status));
      tdStatus.append(statusBadge);

      const tdAction = node("td");
      const testBtn = node("button", "test-btn", "Test");
      testBtn.type = "button";
      testBtn.addEventListener("click", async () => {
        testBtn.disabled = true;
        testBtn.textContent = "…";
        try {
          const res = await fetch(`/v1/sources/${encodeURIComponent(s.id)}/health`, { headers: authHeaders() });
          if (res.ok) {
            testBtn.textContent = "✓ OK";
            testBtn.style.color = "#2e6930";
          } else {
            testBtn.textContent = "× Errore";
            testBtn.style.color = "#c53a22";
          }
        } catch {
          testBtn.textContent = "× Errore";
        }
      });
      tdAction.append(testBtn);

      tr.append(tdName, tdDomain, tdProvider, tdLang, tdStatus, tdAction);
      el.sourcesTableBody.append(tr);
    });
  }

  async function handleCreateSource(e) {
    e.preventDefault();
    const name = el.newSourceName.value.trim();
    const url = el.newSourceUrl.value.trim();
    const lang = el.newSourceLang.value;

    if (!name || !url) return;
    let domain = "custom";
    try {
      domain = new URL(url).hostname.replace(/^www\./, "");
    } catch {
      setStatus("URL feed non valido.", "error");
      return;
    }

    const id = name
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, "-")
      .replace(/^-|-$/g, "")
      .slice(0, 35) + "-" + Math.random().toString(16).slice(2, 6);

    const payload = {
      id,
      name,
      domain,
      family: "press",
      authority: "press",
      access: "rss",
      provider: "rss",
      config: { feeds: [url] },
      languages: [lang],
      tags: ["custom"],
      min_interval_s: 1800,
      status: "active",
      verified: new Date().toISOString().slice(0, 10),
    };

    setStatus("Registrazione e verifica della nuova fonte…", "info");
    try {
      const res = await fetch("/v1/sources", {
        method: "POST",
        headers: { ...authHeaders(), "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });

      if (res.ok) {
        el.newSourceForm.reset();
        setStatus(`Fonte '${name}' creata con successo e registrata nel catalogo!`, "success");
        await loadSources();
      } else {
        const err = await res.json().catch(() => ({}));
        setStatus(`Errore creazione fonte: ${err.detail || res.statusText}`, "error");
      }
    } catch (err) {
      setStatus(`Errore di rete: ${err.message}`, "error");
    }
  }

  // --- Event Listeners ---

  if (el.btnToggleSynthesis && el.synthesisCard) {
    el.btnToggleSynthesis.addEventListener("click", () => {
      const isCollapsed = el.synthesisCard.classList.toggle("is-collapsed");
      el.btnToggleSynthesis.textContent = isCollapsed ? "Espandi" : "Riduci";
      el.btnToggleSynthesis.setAttribute("aria-expanded", String(!isCollapsed));
    });
  }
  if (el.btnProfileSources) el.btnProfileSources.addEventListener("click", openProfileSources);
  if (el.profileSourcesForm) el.profileSourcesForm.addEventListener("submit", saveProfileSources);
  if (el.btnCloseProfileSources) el.btnCloseProfileSources.addEventListener("click", () => el.profileSourcesDialog.close());
  if (el.btnDeskAgent) el.btnDeskAgent.addEventListener("click", () => { if (state.activeTopicId) el.deskAgentDialog.showModal(); else setStatus("Seleziona prima un profilo.", "error"); });
  if (el.btnDeskAgentGlobal) el.btnDeskAgentGlobal.addEventListener("click", () => { if (state.activeTopicId) el.deskAgentDialog.showModal(); else setStatus("Seleziona un argomento per iniziare la conversazione.", "error"); });
  if (el.btnDeleteTopic) el.btnDeleteTopic.addEventListener("click", deleteActiveTopic);
  if (el.deskAgentForm) el.deskAgentForm.addEventListener("submit", askDeskAgent);
  if (el.agentBarForm) el.agentBarForm.addEventListener("submit", askPersistentAgent);
  if (el.btnCloseDeskAgent) el.btnCloseDeskAgent.addEventListener("click", () => el.deskAgentDialog.close());

  if (el.btnRefreshSynthesis) {
    el.btnRefreshSynthesis.addEventListener("click", () => {
      loadSynthesis();
    });
  }

  el.refresh.addEventListener("click", () => {
    loadArticles();
    loadTopics();
    loadSources();
  });

  el.langSelect.addEventListener("change", () => {
    state.lang = el.langSelect.value;
    renderFeed();
    if (state.selected >= 0 && state.articles[state.selected]) {
      renderDetail(state.articles[state.selected]);
    }
    if (state.lang !== "orig") {
      triggerRealtimeTranslation();
      setStatus(`Lingua di visualizzazione impostata su: ${state.lang.toUpperCase()} (Traduzione live).`, "info");
    } else {
      setStatus("Visualizzazione impostata sui testi in lingua originale.", "info");
    }
  });

  el.key.addEventListener("input", () => {
    state.apiKey = el.key.value.trim();
    if (state.apiKey) {
      setStatus("Chiave API inserita. Premi Invio o 'Aggiorna' per convalidarla.", "info");
    }
  });

  el.key.addEventListener("change", () => {
    state.apiKey = el.key.value.trim();
    if (state.apiKey) {
      loadArticles();
      loadTopics();
    }
  });

  el.key.addEventListener("keydown", (event) => {
    if (event.key === "Enter") {
      event.preventDefault();
      state.apiKey = el.key.value.trim();
      loadArticles();
      loadTopics();
    }
  });

  el.clearKey.addEventListener("click", () => {
    state.apiKey = "";
    el.key.value = "";
    el.key.focus();
    setStatus("Chiave API rimossa dalla sessione.", "success");
    loadArticles();
    loadTopics();
  });

  el.btnTogglePause.addEventListener("click", toggleActiveTopicPause);

  el.btnNewTopic.addEventListener("click", () => {
    el.newTopicDialog.showModal();
    el.newTopicSubject.focus();
  });

  el.btnCloseDialog.addEventListener("click", () => el.newTopicDialog.close());
  el.btnCancelTopic.addEventListener("click", () => el.newTopicDialog.close());
  el.newTopicForm.addEventListener("submit", handleCreateTopic);

  if (el.btnSources) {
    el.btnSources.addEventListener("click", () => {
      loadSources();
      el.sourcesDialog.showModal();
    });
  }
  if (el.btnCloseSources) {
    el.btnCloseSources.addEventListener("click", () => el.sourcesDialog.close());
  }
  if (el.newSourceForm) {
    el.newSourceForm.addEventListener("submit", handleCreateSource);
  }
  if (el.sourcesFilter) {
    el.sourcesFilter.addEventListener("input", () => {
      renderSourcesTable(el.sourcesFilter.value);
    });
  }

  el.back.addEventListener("click", () => {
    el.detailPanel.classList.remove("is-open");
    el.feedPanel.classList.remove("detail-open");
    const selected = el.feed.querySelector('[aria-current="true"]');
    if (selected) selected.focus();
  });

  document.addEventListener("keydown", (event) => {
    if (!state.articles.length || ["INPUT", "TEXTAREA", "SELECT"].includes(document.activeElement.tagName)) return;
    if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
    event.preventDefault();
    const next = event.key === "ArrowDown" ? Math.min(state.selected + 1, state.articles.length - 1) : Math.max(state.selected - 1, 0);
    select(next);
    const row = el.feed.querySelector(`[data-index="${next}"]`);
    if (row) row.focus();
  });

  function fmtPct(v) {
    return typeof v === "number" && Number.isFinite(v) ? `${(v * 100).toFixed(2)}%` : "—";
  }

  function currencyPrefix(ccy) {
    if (ccy === "EUR") return "€";
    if (ccy === "GBP") return "£";
    if (ccy === "CHF") return "CHF ";
    return "$";
  }

  function fmtCur(v, ccy = "USD") {
    if (typeof v !== "number" || !Number.isFinite(v)) return "—";
    const pfx = currencyPrefix(ccy);
    const abs = Math.abs(v);
    if (abs >= 1e12) return `${pfx}${(v / 1e12).toFixed(2)}T`;
    if (abs >= 1e9) return `${pfx}${(v / 1e9).toFixed(2)}B`;
    if (abs >= 1e6) return `${pfx}${(v / 1e6).toFixed(2)}M`;
    return `${pfx}${v.toFixed(2)}`;
  }

  function appendInlineMarkdown(parent, rawText) {
    const tokenRe = /(\*\*[^*]+\*\*|`[^`]+`)/g;
    let last = 0;
    let m;
    while ((m = tokenRe.exec(rawText)) !== null) {
      if (m.index > last) parent.append(document.createTextNode(rawText.slice(last, m.index)));
      const tok = m[0];
      if (tok.startsWith("**") && tok.endsWith("**")) {
        parent.append(node("strong", "", tok.slice(2, -2)));
      } else {
        parent.append(node("code", "chat-md-code", tok.slice(1, -1)));
      }
      last = m.index + tok.length;
    }
    if (last < rawText.length) parent.append(document.createTextNode(rawText.slice(last)));
  }

  function renderFormattedText(container, rawText) {
    const lines = String(rawText || "").replace(/\r\n/g, "\n").split("\n");
    let ul = null;
    const flushUl = () => {
      if (ul) {
        container.append(ul);
        ul = null;
      }
    };
    lines.forEach((rawLine) => {
      const line = rawLine.trim();
      if (!line) {
        flushUl();
        return;
      }
      const headingMatch = line.match(/^#{1,4}\s+(.+)$/);
      const boldHeadingMatch = line.match(/^\*\*([^*]+)\*\*:?\s*$/);
      const listMatch = line.match(/^(?:[-*•]|\d+\.)\s+(.+)$/);

      if (headingMatch || boldHeadingMatch) {
        flushUl();
        const h = node("h4", "chat-md-h");
        appendInlineMarkdown(h, (headingMatch ? headingMatch[1] : boldHeadingMatch[1]).replace(/:$/, ""));
        container.append(h);
      } else if (listMatch) {
        if (!ul) ul = node("ul", "chat-md-ul");
        const li = node("li", "");
        appendInlineMarkdown(li, listMatch[1]);
        ul.append(li);
      } else {
        flushUl();
        const p = node("p", "chat-md-p");
        appendInlineMarkdown(p, line);
        container.append(p);
      }
    });
    flushUl();
  }

  function makeKpi(label, val, tone = null) {
    const box = node("div", "stock-kpi");
    const lblEl = node("span", "stock-kpi-label", label);
    if (tone) {
      const wrap = node("span", "kpi-val-wrap");
      const dot = node("span", `light-dot light-${tone}`);
      const valEl = node("span", `stock-kpi-val kpi-tone-${tone}`, val);
      wrap.append(dot, valEl);
      box.append(lblEl, wrap);
    } else {
      box.append(lblEl, node("span", "stock-kpi-val", val));
    }
    return box;
  }

  function toneHighGood(v, greenMin, amberMin) {
    if (typeof v !== "number" || !Number.isFinite(v)) return null;
    if (v >= greenMin) return "green";
    if (v >= amberMin) return "amber";
    return "red";
  }

  function toneRange(v, greenMax, amberMax) {
    if (typeof v !== "number" || !Number.isFinite(v) || v <= 0) return typeof v === "number" && v <= 0 ? "red" : null;
    if (v <= greenMax) return "green";
    if (v <= amberMax) return "amber";
    return "red";
  }

  function toneLowGood(v, greenMax, amberMax) {
    if (typeof v !== "number" || !Number.isFinite(v)) return null;
    if (v <= greenMax) return "green";
    if (v <= amberMax) return "amber";
    return "red";
  }

  function buildSemaforoPills(data) {
    const f = ((data.fundamentals || {}).factors || {}).factors || {};
    const q = f.quality || {};
    const g = f.growth || {};
    const v = f.value || {};
    const sent = ((data.sentiment || {}).overall || {}).avg_sentiment;
    const ret1m = ((data.market || {}).returns || {})["1m"];

    const pills = [
      { name: "Quality", tone: toneHighGood(q.operating_margin ?? q.roe, 0.15, 0.05) },
      { name: "Crescita", tone: toneHighGood(g.revenue_yoy, 0.10, 0.0) },
      { name: "Multipli", tone: toneRange(v.pe, 18, 30) || toneHighGood(v.free_cash_flow_yield, 0.05, 0.02) },
      { name: "Sentiment", tone: typeof sent === "number" ? (sent >= 0.10 ? "green" : sent <= -0.10 ? "red" : "amber") : null },
      { name: "Trend 1M", tone: typeof ret1m === "number" ? (ret1m >= 0.02 ? "green" : ret1m <= -0.05 ? "red" : "amber") : null },
    ];
    const strip = node("div", "semaforo-strip");
    pills.forEach((p) => {
      if (!p.tone) return;
      const pill = node("span", "semaforo-pill");
      pill.append(node("span", `light-dot light-${p.tone}`), document.createTextNode(p.name));
      strip.append(pill);
    });
    return strip;
  }

  function svgEl(tag, attrs = {}) {
    const elNode = document.createElementNS("http://www.w3.org/2000/svg", tag);
    Object.entries(attrs).forEach(([k, v]) => elNode.setAttribute(k, String(v)));
    return elNode;
  }

  function renderGroupedBarChart(title, labels, series) {
    const box = node("div", "chart-box");
    const head = node("div", "chart-title");
    head.append(node("span", "", title));
    const legend = node("div", "chart-legend");
    series.forEach((s) => {
      const item = node("span", "");
      const dot = node("span", "chart-legend-dot");
      dot.style.background = s.color;
      item.append(dot, document.createTextNode(s.name));
      legend.append(item);
    });
    head.append(legend);
    box.append(head);

    if (!labels.length) {
      box.append(node("p", "muted-note", "Dati insufficienti per il grafico."));
      return box;
    }

    const W = 420;
    const H = 155;
    const padL = 8;
    const padR = 8;
    const padT = 18;
    const padB = 26;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;
    const allVals = series.flatMap((s) => s.values.filter((v) => typeof v === "number" && Number.isFinite(v)));
    const maxV = Math.max(0, ...allVals, 1e-9);
    const minV = Math.min(0, ...allVals);
    const span = maxV - minV || 1;
    const zeroY = padT + (maxV / span) * plotH;

    const svg = svgEl("svg", { viewBox: `0 0 ${W} ${H}`, class: "chart-svg" });
    svg.append(svgEl("line", { x1: padL, y1: zeroY, x2: W - padR, y2: zeroY, stroke: "#cbd5e1", "stroke-width": 1 }));

    const groupW = plotW / labels.length;
    const barW = Math.min(22, (groupW * 0.72) / series.length);

    labels.forEach((lbl, gi) => {
      const cx = padL + gi * groupW + groupW / 2;
      const totalGroupW = barW * series.length + (series.length - 1) * 3;
      series.forEach((s, si) => {
        const val = s.values[gi];
        if (typeof val !== "number" || !Number.isFinite(val)) return;
        const h = (Math.abs(val) / span) * plotH;
        const y = val >= 0 ? zeroY - h : zeroY;
        const x = cx - totalGroupW / 2 + si * (barW + 3);
        const rect = svgEl("rect", {
          x: x.toFixed(1),
          y: y.toFixed(1),
          width: barW.toFixed(1),
          height: Math.max(2, h).toFixed(1),
          rx: 3,
          fill: s.color,
        });
        const tip = svgEl("title", {});
        tip.textContent = `${lbl} · ${s.name}: ${s.format ? s.format(val) : val}`;
        rect.append(tip);
        svg.append(rect);
      });
      const txt = svgEl("text", {
        x: cx.toFixed(1),
        y: H - 6,
        "text-anchor": "middle",
        "font-size": 10,
        "font-family": "JetBrains Mono, monospace",
        fill: "#475569",
      });
      txt.textContent = lbl;
      svg.append(txt);
    });
    box.append(svg);
    return box;
  }

  function renderSignedBarChart(title, items) {
    const box = node("div", "chart-box");
    box.append(node("div", "chart-title", title));
    const valid = items.filter((it) => typeof it.value === "number" && Number.isFinite(it.value));
    if (!valid.length) {
      box.append(node("p", "muted-note", "Nessuna metrica disponibile."));
      return box;
    }

    const W = 420;
    const rowH = 22;
    const H = valid.length * rowH + 10;
    const labelW = 92;
    const valW = 58;
    const barAreaW = W - labelW - valW - 12;
    const maxAbs = Math.max(...valid.map((it) => Math.abs(it.value)), 0.01);
    const hasNeg = valid.some((it) => it.value < 0);
    const zeroX = hasNeg ? labelW + barAreaW / 2 : labelW;
    const scaleW = hasNeg ? barAreaW / 2 : barAreaW;

    const svg = svgEl("svg", { viewBox: `0 0 ${W} ${H}`, class: "chart-svg" });
    svg.append(svgEl("line", { x1: zeroX, y1: 4, x2: zeroX, y2: H - 4, stroke: "#cbd5e1", "stroke-width": 1 }));

    valid.forEach((it, idx) => {
      const y = 6 + idx * rowH;
      const lbl = svgEl("text", {
        x: 0,
        y: y + 12,
        "font-size": 10,
        "font-family": "JetBrains Mono, monospace",
        fill: "#475569",
      });
      lbl.textContent = it.label;
      svg.append(lbl);

      const w = (Math.abs(it.value) / maxAbs) * scaleW;
      const x = it.value >= 0 ? zeroX : zeroX - w;
      const color = it.value >= 0 ? "#0d9488" : "#dc2626";
      svg.append(svgEl("rect", {
        x: x.toFixed(1),
        y: y + 3,
        width: Math.max(2, w).toFixed(1),
        height: 12,
        rx: 3,
        fill: color,
      }));

      const valTxt = svgEl("text", {
        x: W - 2,
        y: y + 12,
        "text-anchor": "end",
        "font-size": 10,
        "font-family": "JetBrains Mono, monospace",
        "font-weight": 600,
        fill: color,
      });
      valTxt.textContent = it.format ? it.format(it.value) : `${(it.value * 100).toFixed(1)}%`;
      svg.append(valTxt);
    });
    box.append(svg);
    return box;
  }

  async function loadStockLlmOptions() {
    if (!el.stockLlmSelect) return;
    try {
      const resp = await fetch("/v1/stocks/llm/status", { headers: authHeaders() });
      if (!resp.ok) return;
      const data = await resp.json();
      empty(el.stockLlmSelect);
      const ollamaList = (data.ollama && data.ollama.models) || [];
      const lmsList = (data.lmstudio && data.lmstudio.models) || [];
      el.stockLlmSelect.append(
        new Option(`Auto (${text(data.configured_model, "default")})`, ""),
        new Option("Solo Deterministico (no LLM)", "__none__")
      );
      ollamaList.forEach((m) => {
        el.stockLlmSelect.append(new Option(`Ollama: ${m.replace("ollama/", "")}`, m));
      });
      lmsList.forEach((m) => {
        el.stockLlmSelect.append(new Option(`LM Studio: ${m.replace("lmstudio/", "")}`, m));
      });
      // Auto-select fast local chat model if default is cloud Anthropic without key
      if (String(data.configured_model || "").startsWith("anthropic/") && (ollamaList.length || lmsList.length)) {
        const preferred = ollamaList.find((m) => m.toLowerCase().includes("gemma")) || ollamaList[0] || lmsList[0];
        if (preferred) el.stockLlmSelect.value = preferred;
      }
    } catch {
      // ignore if endpoint unavailable
    }
  }

  function selectedStockLlm() {
    const val = el.stockLlmSelect ? el.stockLlmSelect.value : "";
    if (val === "__none__") return { use_llm: false, llm_model: null };
    return { use_llm: true, llm_model: val || null };
  }

  const STORAGE_WL_KEY = "stocknews_watchlist_v1";
  const STORAGE_CHATS_KEY = "stocknews_chats_v1";

  function loadPersistedStockState() {
    try {
      const savedWl = JSON.parse(localStorage.getItem(STORAGE_WL_KEY) || "null");
      state.watchlist = Array.isArray(savedWl) && savedWl.length ? savedWl : ["NVDA", "AAPL", "MSFT"];
    } catch {
      state.watchlist = ["NVDA", "AAPL", "MSFT"];
    }
    try {
      const savedChats = JSON.parse(localStorage.getItem(STORAGE_CHATS_KEY) || "{}");
      state.chatsByTicker = savedChats && typeof savedChats === "object" ? savedChats : {};
    } catch {
      state.chatsByTicker = {};
    }
    if (!state.stockTicker || !state.watchlist.includes(state.stockTicker)) {
      state.stockTicker = state.watchlist[0] || "";
    }
  }

  function saveWatchlist() {
    try { localStorage.setItem(STORAGE_WL_KEY, JSON.stringify(state.watchlist)); } catch { /* ignore */ }
  }

  function saveChats() {
    try { localStorage.setItem(STORAGE_CHATS_KEY, JSON.stringify(state.chatsByTicker)); } catch { /* ignore */ }
  }

  function renderWatchlistPills() {
    if (!el.wlPills) return;
    empty(el.wlPills);
    state.watchlist.forEach((ticker) => {
      const rep = state.reportsByTicker[ticker];
      const isLoading = state.loadingTickers.has(ticker);
      const pill = node("div", `wl-pill${ticker === state.stockTicker ? " is-active" : ""}`);
      pill.setAttribute("role", "tab");
      pill.setAttribute("aria-selected", String(ticker === state.stockTicker));

      const labelBtn = node("span", "", ticker);
      pill.append(labelBtn);

      if (isLoading) {
        pill.append(node("span", "wl-pill-chg", "…"));
      } else if (rep && rep.market && typeof rep.market.price === "number") {
        const chg = rep.market.change_pct_1d;
        const chgStr = typeof chg === "number" ? ` ${(chg >= 0 ? "+" : "")}${(chg * 100).toFixed(2)}%` : "";
        const chgSpan = node("span", `wl-pill-chg ${typeof chg === "number" ? (chg >= 0 ? "pos" : "neg") : ""}`, `${fmtCur(rep.market.price)}${chgStr}`);
        pill.append(chgSpan);
        if ((rep.contradictions || []).length) {
          pill.append(node("span", "badge hot", `!${rep.contradictions.length}`));
        }
      }

      const rm = node("button", "wl-pill-remove", "×");
      rm.type = "button";
      rm.title = `Rimuovi ${ticker}`;
      rm.addEventListener("click", (e) => {
        e.stopPropagation();
        state.watchlist = state.watchlist.filter((t) => t !== ticker);
        saveWatchlist();
        if (state.stockTicker === ticker) {
          state.stockTicker = state.watchlist[0] || "";
        }
        renderWatchlistPills();
        renderMultichatTabs();
        renderCompareTable();
        if (state.stockTicker) selectActiveStock(state.stockTicker);
      });
      pill.append(rm);

      pill.addEventListener("click", () => selectActiveStock(ticker));
      el.wlPills.append(pill);
    });
  }

  function renderMultichatTabs() {
    if (!el.multichatTabs) return;
    empty(el.multichatTabs);
    state.watchlist.forEach((ticker) => {
      const msgs = state.chatsByTicker[ticker] || [];
      const tab = node("button", `chat-tab${ticker === state.stockTicker ? " is-active" : ""}`, `${ticker} (${Math.ceil(msgs.length / 2)})`);
      tab.type = "button";
      tab.addEventListener("click", () => selectActiveStock(ticker));
      el.multichatTabs.append(tab);
    });
  }

  let activeNewsModalItem = null;
  const newsAnalysisCache = new Map();

  function renderNewsAiResult(res) {
    if (!el.newsModalAiBox) return;
    empty(el.newsModalAiBox);
    const vHead = node("div", "syn-head-row");
    const vCls = res.verdict === "POSITIVA" ? " sent-pos" : res.verdict === "NEGATIVA" ? " sent-neg" : "";
    vHead.append(
      node("span", "specialist-role", res.llm_used ? "Sintesi & Giudizio AI" : "Sintesi & Giudizio"),
      node("span", `badge${vCls}`, text(res.verdict, "NEUTRA"))
    );
    const pSum = node("p", "chat-md-p");
    pSum.append(node("strong", "", "Sintesi: "), document.createTextNode(text(res.summary)));
    const pWhy = node("p", "chat-md-p");
    pWhy.append(node("strong", "", "Motivazione: "), document.createTextNode(text(res.reason)));
    el.newsModalAiBox.append(vHead, pSum, pWhy);
  }

  async function openNewsPreviewModal(article) {
    if (!el.newsPreviewDialog) return;
    activeNewsModalItem = article;
    if (el.newsModalMeta) {
      el.newsModalMeta.textContent = `${text(article.source_domain, "Fonte")} · ${shortDate(article.published_at || article.ingested_at)}`;
    }
    if (el.newsModalTitle) {
      el.newsModalTitle.textContent = text(article.title, "Notizia");
    }
    if (el.newsModalBadges) {
      empty(el.newsModalBadges);
      const sVal = typeof article.sentiment === "number" ? article.sentiment : null;
      const lbl = article.sentiment_label ? article.sentiment_label.toUpperCase() : "SENTIMENT";
      const sentCls = sVal === null ? "" : sVal >= 0.12 ? " sent-pos" : sVal <= -0.12 ? " sent-neg" : "";
      el.newsModalBadges.append(
        node("span", `badge${sentCls}`, sVal !== null ? `${lbl} ${sVal >= 0 ? "+" : ""}${sVal.toFixed(2)}` : "Sentiment n/d")
      );
      if (typeof article.sentiment_confidence === "number") {
        el.newsModalBadges.append(node("span", "badge", `Conf: ${(article.sentiment_confidence * 100).toFixed(0)}%`));
      }
      if (article.sentiment_source) {
        el.newsModalBadges.append(node("span", "badge", `Modello: ${article.sentiment_source}`));
      }
    }
    if (el.newsModalSummary) {
      el.newsModalSummary.textContent = article.summary ? `Estratto RSS originale: ${article.summary}` : "";
    }
    if (el.newsModalExtLink) {
      el.newsModalExtLink.href = article.url || "#";
      el.newsModalExtLink.hidden = !article.url;
    }
    if (el.newsModalAiBox) {
      empty(el.newsModalAiBox);
      el.newsModalAiBox.append(node("span", "muted-note", "⏳ Lettura articolo e sintesi AI nella lingua selezionata in corso…"));
    }
    el.newsPreviewDialog.showModal();

    if (el.newsModalAiBox) {
      const llm = selectedStockLlm();
      const uiLang = state.lang === "en" ? "en" : "it";
      const cacheKey = `${article.url || article.title}||${uiLang}||${llm.llm_model || ""}`;
      if (newsAnalysisCache.has(cacheKey)) {
        renderNewsAiResult(newsAnalysisCache.get(cacheKey));
        return;
      }
      try {
        const body = {
          title: article.title || "Notizia",
          url: article.url || null,
          summary: article.summary || null,
          ticker: state.stockTicker || null,
          lang: uiLang,
          sentiment_label: article.sentiment_label || null,
          sentiment_score: typeof article.sentiment === "number" ? article.sentiment : null,
        };
        if (llm.llm_model) body.llm_model = llm.llm_model;
        const resp = await fetch("/v1/stocks/news/analyze", {
          method: "POST",
          headers: { ...authHeaders(), "Content-Type": "application/json" },
          body: JSON.stringify(body),
        });
        if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
        const res = await resp.json();
        newsAnalysisCache.set(cacheKey, res);
        if (activeNewsModalItem !== article) return;
        renderNewsAiResult(res);
      } catch (err) {
        if (activeNewsModalItem === article && el.newsModalAiBox) {
          empty(el.newsModalAiBox);
          el.newsModalAiBox.append(node("span", "muted-note", `Impossibile generare la sintesi AI: ${err.message}`));
        }
      }
    }
  }

  function makeNewsLink(article, className = "news-item-link", labelOverride = null) {
    const link = node("a", className, labelOverride || article.title);
    link.href = article.url || "#";
    link.addEventListener("click", (e) => {
      e.preventDefault();
      openNewsPreviewModal(article);
    });
    return link;
  }

  function buildBriefingElement(rep) {
    const box = node("div", "multichat-briefing");
    const mkt = rep.market || {};
    const rets = mkt.returns || {};
    const syn = rep.synthesis || {};
    const sent = (rep.sentiment || {}).overall || {};
    const horizons = (rep.sentiment || {}).horizons || {};
    const shortB = horizons.short || {};
    const medB = horizons.medium || {};

    const head = node("div", "briefing-title");
    head.append(
      node("span", "", `Briefing ${rep.ticker} · ${fmtCur(mkt.price)} (${fmtPct(mkt.change_pct_1d)})`),
      node("span", "badge", `Vol ${fmtPct(mkt.volatility_30d_ann)}`)
    );
    box.append(head);

    box.append(node("div", "", text(syn.executive_summary)));

    const ul = node("ul", "briefing-list");
    ul.append(
      node("li", "", `Andamento: 1W ${fmtPct(rets["1w"])} · 1M ${fmtPct(rets["1m"])} · 3M ${fmtPct(rets["3m"])} · 1Y ${fmtPct(rets["1y"])} · 5Y ${fmtPct(rets["5y"])}`),
      node("li", "", `Sentiment (${sent.article_count ?? 0} news): avg ${sent.avg_sentiment !== null && sent.avg_sentiment !== undefined ? sent.avg_sentiment : "n/d"} | Breve (0-7g): ${shortB.article_count ?? 0} (${shortB.avg_sentiment ?? "n/d"}) | Medio: ${medB.article_count ?? 0} (${medB.avg_sentiment ?? "n/d"})`)
    );

    const conflicts = rep.contradictions || [];
    if (conflicts.length) {
      ul.append(node("li", "", `Contraddizioni (${conflicts.length}): ${conflicts[0].description}`));
    }

    const criticalNews = [...(rep.articles || [])]
      .filter((a) => typeof a.sentiment === "number")
      .sort((a, b) => Math.abs(b.sentiment) - Math.abs(a.sentiment))
      .slice(0, 3);
    if (criticalNews.length) {
      const newsLi = node("li", "", "News critiche/rilevanti:");
      const subUl = node("ul", "briefing-list");
      criticalNews.forEach((a) => {
        const item = node("li", "");
        const link = makeNewsLink(a, "briefing-news-link", `[${a.sentiment >= 0 ? "+" : ""}${a.sentiment.toFixed(2)}] ${a.title}`);
        item.append(link);
        subUl.append(item);
      });
      newsLi.append(subUl);
      ul.append(newsLi);
    }

    box.append(ul);
    return box;
  }

  function renderActiveChat() {
    if (!el.stockDiscussLog) return;
    empty(el.stockDiscussLog);
    empty(el.stockFollowups);
    const ticker = state.stockTicker;
    if (!ticker) {
      el.stockDiscussLog.append(node("div", "stock-msg stock-msg-agent", "Aggiungi un ticker alla watchlist per iniziare una chat."));
      return;
    }

    const rep = state.reportsByTicker[ticker];
    if (rep) {
      el.stockDiscussLog.append(buildBriefingElement(rep));
    } else {
      el.stockDiscussLog.append(node("div", "stock-msg stock-msg-agent", `Caricamento briefing completo per ${ticker} in corso…`));
    }

    const msgs = state.chatsByTicker[ticker] || [];
    let lastFollowups = rep
      ? [
        `Riassumi i catalizzatori e le news critiche su ${ticker}`,
        `Il calo recente di ${ticker} e' giustificato dai fondamentali EDGAR?`,
        `Confronta sentiment breve vs medio termine e rischi principali di ${ticker}`,
      ]
      : [];

    msgs.forEach((m) => {
      const box = node("div", `stock-msg ${m.role === "utente" ? "stock-msg-user" : "stock-msg-agent"}`);
      if (m.role !== "utente") {
        const meta = node("div", "chat-msg-meta");
        meta.append(
          node("span", "", m.llmAvailable ? "Analista AI" : "Analisi Deterministica"),
          node("span", "badge", `Ambito: ${text(m.scope, "auto")}`)
        );
        box.append(meta);
      }
      const bodyEl = node("div", "chat-msg-body");
      if (m.role === "utente") {
        bodyEl.textContent = m.content;
      } else {
        renderFormattedText(bodyEl, m.content);
      }
      box.append(bodyEl);
      if (m.sources && m.sources.length) {
        const srcDiv = node("div", "chat-sources");
        m.sources.slice(0, 4).forEach((s) => {
          const a = makeNewsLink(
            { title: s.title, url: s.url, source_domain: s.source },
            "",
            `↗ ${s.source || "Fonte"}: ${s.title}`
          );
          srcDiv.append(a);
        });
        box.append(srcDiv);
      }
      if (m.followups && m.followups.length) lastFollowups = m.followups;
      el.stockDiscussLog.append(box);
    });
    lastFollowups.forEach((q) => {
      const btn = node("button", "stock-followup-btn", q);
      btn.type = "button";
      btn.addEventListener("click", () => submitStockDiscuss(q));
      el.stockFollowups.append(btn);
    });
    el.stockDiscussLog.scrollTop = el.stockDiscussLog.scrollHeight;
  }

  function setStatementPeriod(period) {
    state.statementPeriod = period;
    if (el.btnPeriodAnnual) el.btnPeriodAnnual.classList.toggle("is-active", period === "annual");
    if (el.btnPeriodQuarterly) el.btnPeriodQuarterly.classList.toggle("is-active", period === "quarterly");
    if (state.reportsByTicker[state.stockTicker]) {
      renderStatementsSection(state.reportsByTicker[state.stockTicker]);
    }
  }

  function renderStatementsSection(data) {
    if (!el.stockStatementsCard) return;
    empty(el.stockStatementsCard);
    const fund = data.fundamentals || {};
    const rows = state.statementPeriod === "quarterly" ? (fund.quarterly || []) : (fund.annual || []);
    const srcLabel = fund.source === "yahoo_finance_fundamentals" ? "Yahoo Finance" : "SEC EDGAR";

    const cardHead = node("div", "syn-head-row");
    cardHead.append(
      node("h3", "tag-title", `Bilanci ${state.statementPeriod === "quarterly" ? "Trimestrali" : "Annuali"} (${srcLabel}) · ${rows.length} periodi`)
    );
    const inlineToggle = node("div", "period-toggle");
    const bAnn = node("button", `topic-pill${state.statementPeriod === "annual" ? " is-active" : ""}`, "Annuali");
    bAnn.type = "button";
    bAnn.addEventListener("click", () => setStatementPeriod("annual"));
    const bQtr = node("button", `topic-pill${state.statementPeriod === "quarterly" ? " is-active" : ""}`, "Trimestrali");
    bQtr.type = "button";
    bQtr.addEventListener("click", () => setStatementPeriod("quarterly"));
    inlineToggle.append(bAnn, bQtr);
    cardHead.append(inlineToggle);
    el.stockStatementsCard.append(cardHead);

    if (!rows.length) {
      el.stockStatementsCard.append(node("p", "muted-note", fund.error ? `Fondamentali: ${fund.error}` : "Nessun bilancio disponibile per questo periodo."));
      return;
    }

    const ordered = [...rows].reverse();
    const ccy = fund.currency || (data.market && data.market.currency) || "USD";
    const labels = ordered.map((r) => (r.end || "").slice(0, 7));
    const revs = ordered.map((r) => r.metrics && r.metrics.revenue ? r.metrics.revenue.value : null);
    const nis = ordered.map((r) => r.metrics && r.metrics.net_income ? r.metrics.net_income.value : null);
    const opm = ordered.map((r) => (r.derived ? r.derived.operating_margin : null));
    const fcfs = ordered.map((r) => (r.derived ? r.derived.free_cash_flow : null));

    const chartsRow = node("div", "charts-grid");
    chartsRow.append(
      renderGroupedBarChart(`Ricavi & Utile Netto (${ccy})`, labels, [
        { name: "Ricavi", color: "#020617", values: revs, format: (v) => fmtCur(v, ccy) },
        { name: "Utile Netto", color: "#0d9488", values: nis, format: (v) => fmtCur(v, ccy) },
      ]),
      renderGroupedBarChart(`Free Cash Flow (${ccy})`, labels, [
        { name: "FCF", color: "#0d9488", values: fcfs, format: (v) => fmtCur(v, ccy) },
      ]),
      renderSignedBarChart("Trend Margine Operativo %", ordered.map((r, i) => ({ label: labels[i], value: opm[i], format: fmtPct })).slice(-6))
    );
    el.stockStatementsCard.append(chartsRow);

    const tbl = node("table", "stock-table");
    const ah = node("tr", "");
    ["Fine Periodo", "Ricavi", "Utile Op.", "Utile Netto", "Op. Margin", "FCF"].forEach((h) => ah.append(node("th", "", h)));
    const athead = node("thead", "");
    athead.append(ah);
    const atbody = node("tbody", "");
    rows.forEach((row) => {
      const m = row.metrics || {};
      const d = row.derived || {};
      const tr = node("tr", "");
      tr.append(
        node("td", "", text(row.end)),
        node("td", "", fmtCur(m.revenue && m.revenue.value, ccy)),
        node("td", "", fmtCur(m.operating_income && m.operating_income.value, ccy)),
        node("td", "", fmtCur(m.net_income && m.net_income.value, ccy)),
        node("td", "", fmtPct(d.operating_margin)),
        node("td", "", fmtCur(d.free_cash_flow, ccy))
      );
      atbody.append(tr);
    });
    tbl.append(athead, atbody);
    el.stockStatementsCard.append(tbl);
  }

  function renderNewsSection(data) {
    if (!el.stockNewsCard) return;
    empty(el.stockNewsCard);
    const all = data.articles || [];
    const nowMs = Date.now();
    const filtered = all.filter((a) => {
      if (state.newsHorizonFilter === "all") return true;
      const dt = Date.parse(a.published_at || a.ingested_at || "");
      if (Number.isNaN(dt)) return state.newsHorizonFilter === "short";
      const days = (nowMs - dt) / 86400000;
      if (state.newsHorizonFilter === "short") return days <= 7;
      if (state.newsHorizonFilter === "medium") return days > 7 && days <= 90;
      return days > 90;
    });
    if (!filtered.length) {
      el.stockNewsCard.append(node("p", "muted-note", "Nessuna notizia disponibile per questo filtro/titolo. In modalita' standalone puoi configurare FINNHUB_API_KEY in .env o usare i topic di Newsagent."));
      return;
    }
    const list = node("div", "news-item-list");
    filtered.slice(0, 40).forEach((a) => {
      const row = node("div", "news-item-row");
      const left = node("div", "");
      const link = makeNewsLink(a, "news-item-link");
      const meta = node("div", "news-item-meta", `${text(a.source_domain)} · ${shortDate(a.published_at || a.ingested_at)}${a.sentiment_source ? ` · ${a.sentiment_source}` : ""}`);
      left.append(link, meta);
      const sVal = typeof a.sentiment === "number" ? a.sentiment : null;
      const lbl = a.sentiment_label ? `${a.sentiment_label.slice(0, 3).toUpperCase()} ` : "";
      const sent = sVal !== null ? `${lbl}${sVal >= 0 ? "+" : ""}${sVal.toFixed(2)}` : "n/d";
      const sentCls = sVal === null ? "" : sVal >= 0.12 ? " sent-pos" : sVal <= -0.12 ? " sent-neg" : "";
      const badge = node("span", `badge${sentCls}`, sent);
      row.append(left, badge);
      list.append(row);
    });
    el.stockNewsCard.append(list);
  }

  function renderCompareTable() {
    if (!el.stockCompareCard) return;
    empty(el.stockCompareCard);
    const loaded = state.watchlist.map((t) => state.reportsByTicker[t]).filter(Boolean);
    if (!loaded.length) {
      el.stockCompareCard.append(node("p", "muted-note", "Nessun titolo ancora caricato. Premi 'Aggiorna Tutti' per popolare la tabella comparativa."));
      return;
    }
    const tbl = node("table", "stock-table");
    const thead = node("thead", "");
    const htr = node("tr", "");
    ["Ticker", "Prezzo", "1G", "1M", "1Y", "Ricavi TTM", "ROE", "Op. Margin", "P/E", "Sent. Avg", "Conflitti"].forEach((h) => htr.append(node("th", "", h)));
    thead.append(htr);
    const tbody = node("tbody", "");
    loaded.forEach((rep) => {
      const mkt = rep.market || {};
      const rets = mkt.returns || {};
      const f = ((rep.fundamentals || {}).factors || {}).factors || {};
      const q = f.quality || {};
      const v = f.value || {};
      const ttmRev = (((rep.fundamentals || {}).ttm || {}).metrics || {}).revenue;
      const overallS = ((rep.sentiment || {}).overall || {}).avg_sentiment;
      const tr = node("tr", "compare-row");
      tr.append(
        node("td", "", rep.ticker),
        node("td", "", fmtCur(mkt.price)),
        node("td", "", fmtPct(mkt.change_pct_1d)),
        node("td", "", fmtPct(rets["1m"])),
        node("td", "", fmtPct(rets["1y"])),
        node("td", "", fmtCur(ttmRev && ttmRev.value)),
        node("td", "", fmtPct(q.roe)),
        node("td", "", fmtPct(q.operating_margin)),
        node("td", "", typeof v.pe === "number" ? v.pe.toFixed(2) : "—"),
        node("td", "", typeof overallS === "number" ? overallS.toFixed(2) : "—"),
        node("td", "", String((rep.contradictions || []).length))
      );
      tr.addEventListener("click", () => selectActiveStock(rep.ticker));
      tbody.append(tr);
    });
    tbl.append(thead, tbody);
    el.stockCompareCard.append(tbl);
  }

  function renderStockReport(data) {
    // Section 1: Header
    empty(el.stockHeaderCard);
    const title = node("h3", "", `${data.ticker} — ${text(data.company)} (as_of ${data.as_of})`);
    title.style.margin = "0 0 0.5rem";
    const mkt = data.market || {};
    const ccy = mkt.currency || "USD";
    const kpis = node("div", "stock-kpi-row");
    kpis.append(
      makeKpi("Prezzo", fmtCur(mkt.price, ccy)),
      makeKpi("Var. 1G", fmtPct(mkt.change_pct_1d)),
      makeKpi("Market Cap", fmtCur(mkt.market_cap, ccy)),
      makeKpi("52W Range", `${fmtCur(mkt.low_52w, ccy)} – ${fmtCur(mkt.high_52w, ccy)}`),
      makeKpi("Vol 30G", fmtPct(mkt.volatility_30d_ann)),
      makeKpi("News Analizzate", String(data.total_articles_matched ?? 0)),
      makeKpi("Fonte Prezzi", text(mkt.source))
    );
    el.stockHeaderCard.append(title, kpis);
    const semaforo = buildSemaforoPills(data);
    if (semaforo.children.length) el.stockHeaderCard.append(semaforo);

    // Contradictions
    const conflicts = data.contradictions || [];
    empty(el.stockContradictionsCard);
    if (conflicts.length) {
      el.stockContradictionsCard.hidden = false;
      el.stockContradictionsCard.append(node("h3", "tag-title", `Contraddizioni Rilevate (${conflicts.length})`));
      const ul = node("ul", "");
      conflicts.forEach((c) => ul.append(node("li", "", `[${c.severity.toUpperCase()}] ${c.description}`)));
      el.stockContradictionsCard.append(ul);
    } else {
      el.stockContradictionsCard.hidden = true;
    }

    // Synthesis
    empty(el.stockSynthesisCard);
    el.stockSynthesisCard.hidden = false;
    const syn = data.synthesis || {};
    const synHead = node("div", "syn-head-row");
    synHead.append(
      node("h3", "tag-title", `Sintesi Multi-Agente (${text(syn.status)}${syn.llm_enhanced ? " · AI" : " · Deterministico"})`)
    );
    const btnAi = node("button", "button button-subtle", syn.llm_enhanced ? "✨ Rigenera Analisi AI" : "✨ Approfondisci con AI");
    btnAi.type = "button";
    btnAi.addEventListener("click", () => enhanceStockWithAi(data.ticker, btnAi));
    synHead.append(btnAi);
    el.stockSynthesisCard.append(synHead, node("p", "", text(syn.executive_summary)));

    const takeaways = syn.key_takeaways || [];
    if (takeaways.length) {
      const tkList = node("div", "takeaways-list");
      takeaways.forEach((tk) => {
        const row = node("div", `takeaway-item tone-${text(tk.tone, "neutral")}`);
        row.append(node("span", "takeaway-label", text(tk.label)), node("span", "", text(tk.text)));
        tkList.append(row);
      });
      el.stockSynthesisCard.append(tkList);
    }

    if (syn.narrative_analysis) {
      const aiBox = node("div", "ai-narrative-box");
      renderFormattedText(aiBox, syn.narrative_analysis);
      el.stockSynthesisCard.append(aiBox);
    }

    const specsGrid = node("div", "specialists-grid");
    (syn.specialists || []).forEach((s) => {
      const card = node("div", "specialist-card");
      const sh = node("div", "specialist-head");
      sh.append(node("div", "specialist-role", s.role));
      if (s.verdict) sh.append(node("span", "badge", s.verdict));
      card.append(sh);
      if (Array.isArray(s.bullets) && s.bullets.length) {
        const ul = node("ul", "specialist-bullets");
        s.bullets.forEach((b) => ul.append(node("li", "", b)));
        card.append(ul);
      } else {
        card.append(node("p", "specialist-view", text(s.view)));
      }
      specsGrid.append(card);
    });
    el.stockSynthesisCard.append(specsGrid);

    // Overview scrollable news card
    if (el.stockOverviewNewsCard) {
      empty(el.stockOverviewNewsCard);
      const arts = data.articles || [];
      if (arts.length) {
        el.stockOverviewNewsCard.hidden = false;
        el.stockOverviewNewsCard.append(node("h3", "tag-title", `Ultime News & Sentiment (${arts.length} articoli — scorri)`));
        const scroller = node("div", "news-item-list overview-news-scroll");
        arts.slice(0, 25).forEach((a) => {
          const row = node("div", "news-item-row");
          const left = node("div", "");
          const link = makeNewsLink(a, "news-item-link");
          left.append(link, node("div", "news-item-meta", `${text(a.source_domain)} · ${shortDate(a.published_at || a.ingested_at)}`));
          const sVal = typeof a.sentiment === "number" ? a.sentiment : null;
          const lbl = a.sentiment_label ? `${a.sentiment_label.slice(0, 3).toUpperCase()} ` : "";
          const sentCls = sVal === null ? "" : sVal >= 0.12 ? " sent-pos" : sVal <= -0.12 ? " sent-neg" : "";
          row.append(left, node("span", `badge${sentCls}`, sVal !== null ? `${lbl}${sVal >= 0 ? "+" : ""}${sVal.toFixed(2)}` : "n/d"));
          scroller.append(row);
        });
        el.stockOverviewNewsCard.append(scroller);
      } else {
        el.stockOverviewNewsCard.hidden = true;
      }
    }

    // Section 2: Horizon returns & sentiment
    empty(el.stockHorizonCard);
    const rets = mkt.returns || {};
    const horizonChartGrid = node("div", "charts-grid");
    horizonChartGrid.append(
      renderSignedBarChart("Rendimenti Prezzo Multi-Orizzonte", [
        { label: "1 Settimana", value: rets["1w"], format: fmtPct },
        { label: "1 Mese", value: rets["1m"], format: fmtPct },
        { label: "3 Mesi", value: rets["3m"], format: fmtPct },
        { label: "6 Mesi", value: rets["6m"], format: fmtPct },
        { label: "1 Anno", value: rets["1y"], format: fmtPct },
        { label: "5 Anni", value: rets["5y"], format: fmtPct },
      ]),
      renderSignedBarChart("Sentiment News per Orizzonte", [
        { label: "Breve (0-7g)", value: ((data.sentiment || {}).horizons || {}).short && data.sentiment.horizons.short.avg_sentiment, format: (v) => v.toFixed(2) },
        { label: "Medio (8-90g)", value: ((data.sentiment || {}).horizons || {}).medium && data.sentiment.horizons.medium.avg_sentiment, format: (v) => v.toFixed(2) },
        { label: "Lungo (91-365g)", value: ((data.sentiment || {}).horizons || {}).long && data.sentiment.horizons.long.avg_sentiment, format: (v) => v.toFixed(2) },
        { label: "Storico (>365g)", value: ((data.sentiment || {}).horizons || {}).historical && data.sentiment.horizons.historical.avg_sentiment, format: (v) => v.toFixed(2) },
      ])
    );
    el.stockHorizonCard.append(horizonChartGrid);
    const sentTable = node("table", "stock-table");
    const thead = node("thead", "");
    const htr = node("tr", "");
    ["Orizzonte", "News", "Avg Sent", "Weighted", "Pos / Neu / Neg"].forEach((h) => htr.append(node("th", "", h)));
    thead.append(htr);
    const tbody = node("tbody", "");
    const horizons = (data.sentiment && data.sentiment.horizons) || {};
    ["short", "medium", "long", "historical"].forEach((hk) => {
      const b = horizons[hk] || {};
      const tr = node("tr", "");
      tr.append(
        node("td", "", text(b.label, hk)),
        node("td", "", String(b.article_count ?? 0)),
        node("td", "", b.avg_sentiment !== null && b.avg_sentiment !== undefined ? String(b.avg_sentiment) : "—"),
        node("td", "", b.weighted_sentiment !== null && b.weighted_sentiment !== undefined ? String(b.weighted_sentiment) : "—"),
        node("td", "", `${b.positive_count ?? 0} / ${b.neutral_count ?? 0} / ${b.negative_count ?? 0}`)
      );
      tbody.append(tr);
    });
    sentTable.append(thead, tbody);
    el.stockHorizonCard.append(sentTable);

    // Section 3: Factors & TTM
    empty(el.stockFactorsCard);
    const fund = data.fundamentals || {};
    if (fund.error) {
      el.stockFactorsCard.append(node("p", "muted-note", `EDGAR: ${fund.error}`));
    } else {
      const ttm = fund.ttm || {};
      const tm = ttm.metrics || {};
      const td = ttm.derived || {};
      const f = (fund.factors && fund.factors.factors) || {};
      const q = f.quality || {};
      const g = f.growth || {};
      const v = f.value || {};
      const grid = node("div", "factor-grid");

      const ttmBox = node("div", "factor-box");
      ttmBox.append(node("h4", "", `TTM (${text(ttm.end, "n/d")})`));
      const ttmRow = node("div", "stock-kpi-row");
      ttmRow.append(
        makeKpi("Ricavi TTM", fmtCur(tm.revenue && tm.revenue.value)),
        makeKpi("Utile Netto", fmtCur(tm.net_income && tm.net_income.value)),
        makeKpi("FCF TTM", fmtCur(td.free_cash_flow))
      );
      ttmBox.append(ttmRow);

      const qBox = node("div", "factor-box");
      qBox.append(node("h4", "", "Quality"));
      const qRow = node("div", "stock-kpi-row");
      qRow.append(
        makeKpi("ROE", fmtPct(q.roe), toneHighGood(q.roe, 0.15, 0.05)),
        makeKpi("ROA", fmtPct(q.roa), toneHighGood(q.roa, 0.08, 0.03)),
        makeKpi("Op. Margin", fmtPct(q.operating_margin), toneHighGood(q.operating_margin, 0.15, 0.05)),
        makeKpi("Net Margin", fmtPct(q.net_margin), toneHighGood(q.net_margin, 0.10, 0.03)),
        makeKpi("FCF Margin", fmtPct(q.free_cash_flow_margin), toneHighGood(q.free_cash_flow_margin, 0.10, 0.03)),
        makeKpi("Current Ratio", typeof q.current_ratio === "number" ? q.current_ratio.toFixed(2) : "—", toneHighGood(q.current_ratio, 1.5, 1.0)),
        makeKpi("LT Debt/Eq", typeof q.long_term_debt_to_equity === "number" ? q.long_term_debt_to_equity.toFixed(2) : "—", toneLowGood(q.long_term_debt_to_equity, 0.6, 1.5))
      );
      qBox.append(qRow);

      const gBox = node("div", "factor-box");
      gBox.append(node("h4", "", "Growth (YoY)"));
      const gRow = node("div", "stock-kpi-row");
      gRow.append(
        makeKpi("Ricavi YoY", fmtPct(g.revenue_yoy), toneHighGood(g.revenue_yoy, 0.10, 0.0)),
        makeKpi("Utile YoY", fmtPct(g.net_income_yoy), toneHighGood(g.net_income_yoy, 0.10, 0.0)),
        makeKpi("EPS YoY", fmtPct(g.eps_diluted_yoy), toneHighGood(g.eps_diluted_yoy, 0.10, 0.0))
      );
      gBox.append(gRow);

      const vBox = node("div", "factor-box");
      vBox.append(node("h4", "", "Value (Multipli)"));
      const vRow = node("div", "stock-kpi-row");
      vRow.append(
        makeKpi("P/E", typeof v.pe === "number" ? v.pe.toFixed(2) : "—", toneRange(v.pe, 18, 30)),
        makeKpi("P/B", typeof v.pb === "number" ? v.pb.toFixed(2) : "—", toneRange(v.pb, 2.5, 5.0)),
        makeKpi("Earnings Yield", fmtPct(v.earnings_yield), toneHighGood(v.earnings_yield, 0.06, 0.03)),
        makeKpi("FCF Yield", fmtPct(v.free_cash_flow_yield), toneHighGood(v.free_cash_flow_yield, 0.05, 0.02)),
        makeKpi("Book/Market", fmtPct(v.book_to_market), toneHighGood(v.book_to_market, 0.40, 0.20))
      );
      vBox.append(vRow);

      grid.append(ttmBox, qBox, gBox, vBox);
      const metricsChart = renderSignedBarChart("Metriche Quality & Growth (%)", [
        { label: "ROE", value: q.roe, format: fmtPct },
        { label: "ROA", value: q.roa, format: fmtPct },
        { label: "Op. Margin", value: q.operating_margin, format: fmtPct },
        { label: "Net Margin", value: q.net_margin, format: fmtPct },
        { label: "FCF Margin", value: q.free_cash_flow_margin, format: fmtPct },
        { label: "Ricavi YoY", value: g.revenue_yoy, format: fmtPct },
        { label: "Utile YoY", value: g.net_income_yoy, format: fmtPct },
      ]);
      el.stockFactorsCard.append(grid, metricsChart);
    }

    renderStatementsSection(data);
    renderNewsSection(data);
    renderCompareTable();
  }

  async function enhanceStockWithAi(symbol, btnEl) {
    const llm = selectedStockLlm();
    if (!llm.use_llm) {
      setStatus("Seleziona un modello Ollama o LM Studio nel menu LLM per l'analisi AI.", "error");
      return;
    }
    if (btnEl) {
      btnEl.disabled = true;
      btnEl.textContent = "⏳ Elaborazione AI…";
    }
    try {
      const llmBody = { include_live_news: true, use_llm: true };
      if (llm.llm_model) llmBody.llm_model = llm.llm_model;
      if (el.wlAsofInput && el.wlAsofInput.value) llmBody.as_of = el.wlAsofInput.value;
      const resp = await fetch(`/v1/stocks/${encodeURIComponent(symbol)}/report`, {
        method: "POST",
        headers: { ...authHeaders(), "Content-Type": "application/json" },
        body: JSON.stringify(llmBody),
      });
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
      const enhanced = await resp.json();
      if (enhanced && enhanced.synthesis && enhanced.synthesis.llm_enhanced) {
        const curSyn = state.reportsByTicker[symbol].synthesis || {};
        state.reportsByTicker[symbol].synthesis = {
          ...curSyn,
          narrative_analysis: enhanced.synthesis.narrative_analysis,
          llm_enhanced: true,
        };
        if (state.stockTicker === symbol) renderStockReport(state.reportsByTicker[symbol]);
        setStatus(`Analisi AI completata per ${symbol}.`, "success");
      } else {
        setStatus(`Modello LLM non raggiungibile o timeout per ${symbol}: mantenuta sintesi deterministica.`, "error");
      }
    } catch (err) {
      setStatus(`Errore sintesi AI ${symbol}: ${err.message}`, "error");
    } finally {
      if (btnEl) {
        btnEl.disabled = false;
        btnEl.textContent = "✨ Rigenera Analisi AI";
      }
    }
  }

  async function fetchStockReport(ticker, { force = false } = {}) {
    const symbol = ticker.trim().toUpperCase();
    if (!symbol) return;
    if (!state.watchlist.includes(symbol)) {
      state.watchlist.push(symbol);
      saveWatchlist();
    }
    if (!force && state.reportsByTicker[symbol]) {
      renderWatchlistPills();
      if (state.stockTicker === symbol) renderStockReport(state.reportsByTicker[symbol]);
      return;
    }
    state.loadingTickers.add(symbol);
    renderWatchlistPills();
    if (state.stockTicker === symbol && el.stockLoadingBanner) {
      el.stockLoadingBanner.hidden = false;
      el.stockLoadingBanner.textContent = `Raccolta dati EDGAR, prezzi e news multi-orizzonte per ${symbol}…`;
    }
    try {
      const llm = selectedStockLlm();
      const baseBody = { include_live_news: true, use_llm: false };
      if (el.wlAsofInput && el.wlAsofInput.value) baseBody.as_of = el.wlAsofInput.value;
      const resp = await fetch(`/v1/stocks/${encodeURIComponent(symbol)}/report`, {
        method: "POST",
        headers: { ...authHeaders(), "Content-Type": "application/json" },
        body: JSON.stringify(baseBody),
      });
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
      const data = await resp.json();
      state.reportsByTicker[symbol] = data;
      setStatus(`Dati ${symbol} caricati.${llm.use_llm ? " Sintesi LLM in elaborazione…" : ""}`, "success");
      if (state.stockTicker === symbol) {
        renderStockReport(data);
        renderActiveChat();
      } else {
        renderCompareTable();
      }

      if (llm.use_llm) {
        const llmBody = { include_live_news: true, use_llm: true };
        if (llm.llm_model) llmBody.llm_model = llm.llm_model;
        if (baseBody.as_of) llmBody.as_of = baseBody.as_of;
        fetch(`/v1/stocks/${encodeURIComponent(symbol)}/report`, {
          method: "POST",
          headers: { ...authHeaders(), "Content-Type": "application/json" },
          body: JSON.stringify(llmBody),
        })
          .then((r) => (r.ok ? r.json() : null))
          .then((enhanced) => {
            if (!enhanced || !enhanced.synthesis || !enhanced.synthesis.llm_enhanced) return;
            const curSyn = state.reportsByTicker[symbol].synthesis || {};
            state.reportsByTicker[symbol].synthesis = {
              ...curSyn,
              narrative_analysis: enhanced.synthesis.narrative_analysis,
              llm_enhanced: true,
            };
            if (state.stockTicker === symbol) renderStockReport(state.reportsByTicker[symbol]);
            setStatus(`Analisi completa ${symbol} (con sintesi LLM).`, "success");
          })
          .catch(() => { /* keep deterministic report */ });
      }
    } catch (err) {
      setStatus(`Errore analisi ${symbol}: ${err.message}`, "error");
    } finally {
      state.loadingTickers.delete(symbol);
      if (state.stockTicker === symbol && el.stockLoadingBanner) el.stockLoadingBanner.hidden = true;
      renderWatchlistPills();
    }
  }

  function renderFilingsSection(data) {
    if (!el.filingsTableWrap) return;
    empty(el.filingsTableWrap);
    if (el.filingsSectionsPreview) empty(el.filingsSectionsPreview);

    if (el.filingsStatusNotes) {
      const notes = (data.notes || []).join(" · ");
      el.filingsStatusNotes.textContent = notes || `Documenti ufficiali archiviati per ${data.ticker}: ${data.total_archived ?? 0}`;
    }

    if (el.filingsAiReport) {
      empty(el.filingsAiReport);
      if (data.ai_document_report) {
        el.filingsAiReport.hidden = false;
        renderFormattedText(el.filingsAiReport, data.ai_document_report);
      } else {
        el.filingsAiReport.hidden = true;
      }
    }

    const summary = data.document_summary || {};
    const sections = summary.highlighted_sections || {};
    if (el.filingsSectionsPreview) {
      Object.entries(sections).slice(0, 4).forEach(([secKey, secObj]) => {
        const card = node("div", "specialist-card");
        const head = node("div", "specialist-head");
        head.append(
          node("div", "specialist-role", secKey.replace(/_/g, " ")),
          node("span", "badge", text(secObj.source_kind))
        );
        const excerpt = node("p", "specialist-view", `${text(secObj.filing_title)}: ${String(secObj.excerpt || "").slice(0, 220)}…`);
        card.append(head, excerpt);
        el.filingsSectionsPreview.append(card);
      });
    }

    const filings = data.filings || [];
    if (!filings.length) {
      el.filingsTableWrap.append(node("p", "muted-note", "Nessun documento archiviato ancora per questo titolo."));
      return;
    }

    const tbl = node("table", "stock-table");
    const thead = node("thead", "");
    const htr = node("tr", "");
    ["Fonte", "Tipo", "Documento", "Periodo / Data", "Stato"].forEach((h) => htr.append(node("th", "", h)));
    thead.append(htr);
    const tbody = node("tbody", "");
    filings.forEach((f) => {
      const tr = node("tr", "");
      const docCell = node("td", "");
      const a = node("a", "news-item-link", text(f.title));
      a.href = f.url;
      a.target = "_blank";
      a.rel = "noopener noreferrer";
      docCell.append(a);
      tr.append(
        node("td", "", text(f.source_kind)),
        node("td", "", text(f.doc_type)),
        docCell,
        node("td", "", text(f.period_end || f.filed_at || "—")),
        node("td", "", text(f.status))
      );
      tbody.append(tr);
    });
    tbl.append(thead, tbody);
    el.filingsTableWrap.append(tbl);
  }

  async function loadArchivedFilings(ticker) {
    if (!ticker || !el.filingsTableWrap) return;
    try {
      const resp = await fetch(`/v1/stocks/${encodeURIComponent(ticker)}/filings`, { headers: authHeaders() });
      if (!resp.ok) return;
      const data = await resp.json();
      renderFilingsSection(data);
    } catch {
      // ignore
    }
  }

  async function discoverAndAnalyzeFilings(event) {
    if (event) event.preventDefault();
    const ticker = state.stockTicker;
    if (!ticker) return;
    if (el.btnDiscoverFilings) {
      el.btnDiscoverFilings.disabled = true;
      el.btnDiscoverFilings.textContent = "⏳ Ricerca & Estrazione in corso…";
    }
    if (el.filingsStatusNotes) {
      el.filingsStatusNotes.textContent = `Ricerca bilanci ufficiali (SEC EDGAR / ESEF / Investor Relations) per ${ticker}…`;
    }
    try {
      const llm = selectedStockLlm();
      const body = { max_downloads: 5, use_llm: llm.use_llm };
      if (llm.llm_model) body.llm_model = llm.llm_model;
      const irUrl = el.irUrlInput ? el.irUrlInput.value.trim() : "";
      if (irUrl) body.ir_url = irUrl;
      const resp = await fetch(`/v1/stocks/${encodeURIComponent(ticker)}/filings/discover`, {
        method: "POST",
        headers: { ...authHeaders(), "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
      const data = await resp.json();
      renderFilingsSection(data);
      setStatus(`Archiviati ${data.total_archived} documenti ufficiali per ${ticker}.`, "success");
    } catch (err) {
      if (el.filingsStatusNotes) el.filingsStatusNotes.textContent = `Errore ricerca documenti: ${err.message}`;
    } finally {
      if (el.btnDiscoverFilings) {
        el.btnDiscoverFilings.disabled = false;
        el.btnDiscoverFilings.textContent = "🔍 Cerca, Archivia & Analizza Documenti";
      }
    }
  }

  function selectActiveStock(ticker) {
    const symbol = ticker.trim().toUpperCase();
    state.stockTicker = symbol;
    renderWatchlistPills();
    renderMultichatTabs();
    renderActiveChat();
    loadArchivedFilings(symbol);
    if (state.reportsByTicker[symbol]) {
      renderStockReport(state.reportsByTicker[symbol]);
    } else {
      fetchStockReport(symbol);
    }
  }

  async function submitStockDiscuss(question) {
    const ticker = state.stockTicker;
    if (!ticker || !question) return;
    if (!state.chatsByTicker[ticker]) state.chatsByTicker[ticker] = [];
    state.chatsByTicker[ticker].push({ role: "utente", content: question });
    saveChats();
    renderMultichatTabs();
    renderActiveChat();

    const pendingMsg = node("div", "stock-msg stock-msg-agent", `[${ticker}] Analisi ed espansione ricerca in corso…`);
    el.stockDiscussLog.append(pendingMsg);
    el.stockDiscussLog.scrollTop = el.stockDiscussLog.scrollHeight;

    try {
      const llm = selectedStockLlm();
      const historyPayload = state.chatsByTicker[ticker].slice(-8).map((m) => ({ role: m.role, content: m.content }));
      const body = {
        question,
        history: historyPayload,
        expand_scope: (el.stockExpandScope && el.stockExpandScope.value) || "auto",
      };
      if (llm.llm_model) body.llm_model = llm.llm_model;
      if (el.wlAsofInput && el.wlAsofInput.value) body.as_of = el.wlAsofInput.value;
      const resp = await fetch(`/v1/stocks/${encodeURIComponent(ticker)}/discuss`, {
        method: "POST",
        headers: { ...authHeaders(), "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
      const data = await resp.json();
      state.chatsByTicker[ticker].push({
        role: "agente",
        content: data.answer,
        scope: data.expanded_scope,
        llmAvailable: Boolean(data.llm_available),
        sources: data.sources || [],
        followups: data.suggested_followups || [],
      });
      saveChats();
      renderMultichatTabs();
      renderActiveChat();
    } catch (err) {
      pendingMsg.textContent = `Errore discussione (${ticker}): ${err.message}`;
    }
  }

  function switchMainView(viewName) {
    state.activeView = viewName;
    if (el.viewStocks) el.viewStocks.hidden = viewName !== "stocks";
    if (el.viewFeed) el.viewFeed.hidden = viewName !== "feed";
    if (el.navTabStocks) el.navTabStocks.classList.toggle("is-active", viewName === "stocks");
    if (el.navTabFeed) el.navTabFeed.classList.toggle("is-active", viewName === "feed");
  }

  // Wire vertical stock workstation
  if (el.navTabStocks && el.navTabFeed) {
    el.navTabStocks.addEventListener("click", () => switchMainView("stocks"));
    el.navTabFeed.addEventListener("click", () => switchMainView("feed"));
  }
  let searchTimer = null;
  let searchItems = [];
  let searchHighlight = -1;

  function hideSearchDropdown() {
    if (!el.wlSearchResults) return;
    el.wlSearchResults.hidden = true;
    searchItems = [];
    searchHighlight = -1;
  }

  function pickSearchSymbol(symbol) {
    hideSearchDropdown();
    if (el.wlTickerInput) el.wlTickerInput.value = "";
    const sym = symbol.trim().toUpperCase();
    if (!sym) return;
    if (!state.watchlist.includes(sym)) state.watchlist.push(sym);
    saveWatchlist();
    selectActiveStock(sym);
  }

  function renderSearchResults(items) {
    if (!el.wlSearchResults) return;
    empty(el.wlSearchResults);
    searchItems = items || [];
    searchHighlight = -1;
    if (!searchItems.length) {
      el.wlSearchResults.hidden = true;
      return;
    }
    searchItems.forEach((item, idx) => {
      const btn = node("button", "wl-search-item");
      btn.type = "button";
      btn.setAttribute("role", "option");
      btn.dataset.idx = String(idx);
      btn.append(
        node("span", "wl-search-sym", item.symbol),
        node("span", "wl-search-name", item.name),
        node("span", "wl-search-exch", item.exchange || item.type || "EQUITY")
      );
      btn.addEventListener("mousedown", (e) => {
        e.preventDefault();
        pickSearchSymbol(item.symbol);
      });
      el.wlSearchResults.append(btn);
    });
    el.wlSearchResults.hidden = false;
  }

  async function queryStockSearch(q) {
    try {
      const resp = await fetch(`/v1/stocks/search?q=${encodeURIComponent(q)}&limit=8`, { headers: authHeaders() });
      if (!resp.ok) return [];
      return await resp.json();
    } catch {
      return [];
    }
  }

  if (el.wlTickerInput && el.wlSearchResults) {
    el.wlTickerInput.addEventListener("input", () => {
      const q = (el.wlTickerInput.value || "").trim();
      if (searchTimer) clearTimeout(searchTimer);
      if (q.length < 2) {
        hideSearchDropdown();
        return;
      }
      searchTimer = setTimeout(async () => {
        const items = await queryStockSearch(q);
        if ((el.wlTickerInput.value || "").trim() === q) renderSearchResults(items);
      }, 220);
    });

    el.wlTickerInput.addEventListener("keydown", (e) => {
      if (el.wlSearchResults.hidden || !searchItems.length) return;
      if (e.key === "ArrowDown") {
        e.preventDefault();
        searchHighlight = Math.min(searchHighlight + 1, searchItems.length - 1);
      } else if (e.key === "ArrowUp") {
        e.preventDefault();
        searchHighlight = Math.max(searchHighlight - 1, 0);
      } else if (e.key === "Escape") {
        hideSearchDropdown();
        return;
      } else if (e.key === "Enter" && searchHighlight >= 0) {
        e.preventDefault();
        pickSearchSymbol(searchItems[searchHighlight].symbol);
        return;
      } else {
        return;
      }
      el.wlSearchResults.querySelectorAll(".wl-search-item").forEach((n, i) => {
        n.classList.toggle("is-highlighted", i === searchHighlight);
      });
    });

    el.wlTickerInput.addEventListener("blur", () => {
      setTimeout(hideSearchDropdown, 160);
    });
  }

  if (el.wlAddForm) {
    el.wlAddForm.addEventListener("submit", async (e) => {
      e.preventDefault();
      const raw = (el.wlTickerInput.value || "").trim();
      if (!raw) return;
      hideSearchDropdown();
      el.wlTickerInput.value = "";

      // Comma-separated explicit tickers
      if (raw.includes(",")) {
        const syms = raw.toUpperCase().split(/[,\s]+/).filter(Boolean);
        syms.forEach((sym) => { if (!state.watchlist.includes(sym)) state.watchlist.push(sym); });
        saveWatchlist();
        if (syms[0]) selectActiveStock(syms[0]);
        return;
      }

      // If user typed a commercial name (e.g. "Google", "Eni", "Intesa Sanpaolo"), resolve via search
      const looksLikeName = /\s/.test(raw) || raw !== raw.toUpperCase() || raw.length > 6;
      if (looksLikeName && !raw.includes(".")) {
        setStatus(`Ricerca titolo per "${raw}"…`);
        const matches = await queryStockSearch(raw);
        if (matches.length) {
          pickSearchSymbol(matches[0].symbol);
          return;
        }
      }
      pickSearchSymbol(raw.toUpperCase());
    });
  }
  if (el.btnRefreshAllStocks) {
    el.btnRefreshAllStocks.addEventListener("click", () => {
      state.watchlist.forEach((t) => fetchStockReport(t, { force: true }));
    });
  }
  if (el.btnPeriodAnnual && el.btnPeriodQuarterly) {
    el.btnPeriodAnnual.addEventListener("click", () => setStatementPeriod("annual"));
    el.btnPeriodQuarterly.addEventListener("click", () => setStatementPeriod("quarterly"));
  }
  if (el.newsHorizonButtons) {
    el.newsHorizonButtons.forEach((btn) => {
      btn.addEventListener("click", () => {
        state.newsHorizonFilter = btn.dataset.newsHorizon || "all";
        el.newsHorizonButtons.forEach((b) => b.classList.toggle("is-active", b === btn));
        if (state.reportsByTicker[state.stockTicker]) renderNewsSection(state.reportsByTicker[state.stockTicker]);
      });
    });
  }
  if (el.btnClearStockChat) {
    el.btnClearStockChat.addEventListener("click", () => {
      if (!state.stockTicker) return;
      state.chatsByTicker[state.stockTicker] = [];
      saveChats();
      renderMultichatTabs();
      renderActiveChat();
    });
  }
  if (el.stockDiscussForm) {
    el.stockDiscussForm.addEventListener("submit", (e) => {
      e.preventDefault();
      const q = (el.stockDiscussInput.value || "").trim();
      if (!q) return;
      el.stockDiscussInput.value = "";
      submitStockDiscuss(q);
    });
  }

  if (el.filingsDiscoverForm) {
    el.filingsDiscoverForm.addEventListener("submit", discoverAndAnalyzeFilings);
  }
  if (el.newsPreviewDialog) {
    if (el.btnCloseNewsModal) el.btnCloseNewsModal.addEventListener("click", () => el.newsPreviewDialog.close());
    if (el.btnNewsModalDone) el.btnNewsModalDone.addEventListener("click", () => el.newsPreviewDialog.close());
    el.newsPreviewDialog.addEventListener("click", (e) => {
      if (e.target === el.newsPreviewDialog) el.newsPreviewDialog.close();
    });
    if (el.btnNewsAskAi) {
      el.btnNewsAskAi.addEventListener("click", () => {
        if (!activeNewsModalItem) return;
        const title = activeNewsModalItem.title || "";
        el.newsPreviewDialog.close();
        submitStockDiscuss(`Analizza l'impatto sul titolo di questa notizia: "${title}"`);
      });
    }
  }

  // Initial load
  loadPersistedStockState();
  loadStockLlmOptions();
  renderWatchlistPills();
  renderMultichatTabs();
  renderActiveChat();
  if (state.stockTicker) {
    fetchStockReport(state.stockTicker);
    loadArchivedFilings(state.stockTicker);
  }

  loadTopics();
  loadSources();
  loadArticles();
})();
