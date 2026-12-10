# Valutazione preliminare — dashboard feed

**Esito preliminare:** AMMESSO CON MISURE.

## Perimetro

La dashboard visualizza metadati e riassunti di articoli già raccolti da Newsagent. Non raccoglie nuovi dati dell'operatore, non esegue tracking e non salva la chiave API nel browser. La chiave, se inserita, resta soltanto nella memoria della pagina per effettuare chiamate autentiche all'API.

## Classificazione

- **GDPR:** il feed può contenere dati personali incidentalmente presenti in contenuti giornalistici. L'accesso dell'operatore e la chiave API sono dati personali/di sicurezza da proteggere.
- **AI Act:** la dashboard presenta risultati di classificazione e ranking, ma non prende decisioni con effetti giuridici o analogamente significativi. È un sistema di supporto informativo a rischio limitato, con supervisione umana dell'operatore.
- **DPIA/FRIA:** non necessarie per questa sola pagina, salvo introduzione di profilazione degli utenti, monitoraggio sistematico, categorie particolari di dati o un impiego in un dominio ad alto rischio.

## Controlli tecnici adottati

1. Nessun analytics, cookie, localStorage o sessionStorage.
2. Chiave API inviata solo nell'header `X-API-Key`, mai in URL, log o persistenza browser.
3. Rendering lato client tramite API DOM testuali; URL e contenuti ricevuti non sono interpretati come HTML.
4. Link esterni aperti con `noopener,noreferrer`.
5. Pagina `noindex` e autenticazione dell'API mantenuta lato server.

## Bridge MCP locale

Il bridge MCP `stdio` consente a un coding agent locale di consultare feed, fonti e stato dello
scraper e, con istruzione esplicita dell'operatore, creare topic. Non introduce un nuovo fornitore
AI, non registra prompt dell'agente e non invia dati fuori dalla macchina per impostazione
predefinita: accetta soltanto un endpoint API loopback. Le configurazioni delle fonti vengono
escluse dagli strumenti MCP perché possono contenere URL con token. L'eventuale credenziale di
produzione resta nell'ambiente del processo MCP e non nella configurazione dell'agente.

## Condizioni prima della produzione

Il titolare/deployer deve definire informativa privacy, tempi di conservazione di articoli e log, base giuridica per gli eventuali dati personali incidentali e accordi/DPA con i fornitori LLM. Se i contenuti sono inviati a modelli o servizi fuori SEE, devono essere verificati trasferimenti, sub-responsabili e misure contrattuali. Non usare il ranking automatico come unico criterio per decisioni su persone.

