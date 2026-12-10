@echo off
setlocal
cd /d "%~dp0"

echo ==================================================
echo  StockNews Agent - Setup Post-Clonazione (Windows)
echo ==================================================

where uv >nul 2>&1
if errorlevel 1 (
  echo [1/4] Installazione di uv...
  powershell -ExecutionPolicy ByPass -Command "irm https://astral.sh/uv/install.ps1 | iex"
  set "PATH=%USERPROFILE%\.local\bin;%USERPROFILE%\.cargo\bin;%PATH%"
) else (
  echo [1/4] uv trovato.
)

echo [2/4] Sincronizzazione workspace e dipendenze (.venv)...
uv sync --all-packages
if errorlevel 1 (
  echo ERRORE durante uv sync --all-packages.
  pause
  exit /b 1
)

echo [3/4] Verifica file .env...
if not exist ".env" (
  if exist ".env.example" (
    copy /Y ".env.example" ".env" >nul
    echo Creato .env da .env.example.
  )
) else (
  echo .env gia' presente, nessuna sovrascrittura.
)

echo [4/4] Verifica server MCP (stdio)...
uv run --quiet python -c "import asyncio, newsagent.mcp.server as s; print('MCP OK:', len(asyncio.run(s.mcp.list_tools())), 'tool disponibili')"
if errorlevel 1 (
  echo ATTENZIONE: verifica MCP non riuscita. Controlla Python/uv.
)

echo.
echo ==================================================
echo  Setup completato!
echo ==================================================
echo - Avvia dashboard standalone: avvio_standalone.bat
echo - Claude Code: rileva automaticamente .mcp.json nella cartella.
echo - Codex CLI (~/.codex/config.toml):
echo     [mcp_servers.stocknews-agent]
echo     command = "uv"
echo     args = ["run", "--directory", "%CD%", "--quiet", "python", "-m", "newsagent.mcp"]
echo     env = { NEWSAGENT_MCP_STANDALONE = "1" }
echo ==================================================
pause
