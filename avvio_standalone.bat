@echo off
setlocal
cd /d "%~dp0"

if not exist ".venv\Scripts\python.exe" (
  echo ERRORE: ambiente .venv non trovato. Esegui "uv sync --all-packages" prima dell'avvio.
  pause
  exit /b 1
)

if "%SEC_USER_AGENT%"=="" (
  set "SEC_USER_AGENT=MDQuantLab Research research@mdquantlab.local"
)

echo Avvio StockNews Agent in modalita' STANDALONE su http://127.0.0.1:8081/ ...
echo (Supporta SEC EDGAR, Yahoo Finance/Finnhub, Ollama e LM Studio senza Docker/Postgres)
start "StockNews Dashboard" "http://127.0.0.1:8081/"
.venv\Scripts\python.exe -m newsagent.api.standalone --host 127.0.0.1 --port 8081
