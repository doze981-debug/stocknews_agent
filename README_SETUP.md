# StockNews Agent — Quickstart Post-Clonazione

## 1. Setup automatico (una sola volta dopo `git clone`)

- **Windows:** doppio clic su `setup.bat` oppure da terminale:
  ```powershell
  .\setup.bat
  ```
- **macOS / Linux:**
  ```bash
  chmod +x setup.sh && ./setup.sh
  ```

Lo script installa `uv` se mancante, crea `.venv` con `uv sync --all-packages`, inizializza `.env` da `.env.example` e verifica l'avvio del server MCP `stdio`.

## 2. Avvio Dashboard Standalone

- **Windows:** esegui `avvio_standalone.bat` (apre `http://127.0.0.1:8081/`)
- **macOS / Linux:**
  ```bash
  uv run python -m newsagent.api.standalone --host 127.0.0.1 --port 8081
  ```

## 3. Collegamento MCP (Claude Code / Claude Desktop / Codex)

- **Claude Code:** automatico aprendo la cartella del progetto tramite [`.mcp.json`](.mcp.json).
- **Codex CLI (`~/.codex/config.toml`):** usa il blocco stampato al termine di `setup.bat` / `setup.sh` (include `--directory` sul percorso locale del clone).
- **Claude Desktop (`claude_desktop_config.json`):**
  ```json
  {
    "mcpServers": {
      "stocknews-agent": {
        "command": "uv",
        "args": ["run", "--directory", "<PERCORSO_REPO_CLONATA>", "--quiet", "python", "-m", "newsagent.mcp"],
        "env": { "NEWSAGENT_MCP_STANDALONE": "1" }
      }
    }
  }
  ```
