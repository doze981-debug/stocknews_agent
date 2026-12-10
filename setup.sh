#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
REPO_DIR="$(pwd)"

echo "=================================================="
echo " StockNews Agent - Setup Post-Clonazione"
echo "=================================================="

if ! command -v uv >/dev/null 2>&1; then
  echo "[1/4] Installazione di uv..."
  curl -LsSf https://astral.sh/uv/install.sh | sh
  export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
else
  echo "[1/4] uv trovato."
fi

echo "[2/4] Sincronizzazione workspace e dipendenze (.venv)..."
uv sync --all-packages

echo "[3/4] Verifica file .env..."
if [ ! -f ".env" ] && [ -f ".env.example" ]; then
  cp ".env.example" ".env"
  echo "Creato .env da .env.example."
else
  echo ".env gia' presente o .env.example assente."
fi

echo "[4/4] Verifica server MCP (stdio)..."
uv run --quiet python - <<'PY'
import asyncio
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

async def main():
    params = StdioServerParameters(
        command="uv",
        args=["run", "--quiet", "python", "-m", "newsagent.mcp"],
        env={"NEWSAGENT_MCP_STANDALONE": "1"},
    )
    async with stdio_client(params) as (r, w):
        async with ClientSession(r, w) as s:
            await s.initialize()
            res = await s.list_tools()
            print(f"MCP OK: {len(res.tools)} tool disponibili")

asyncio.run(main())
PY

echo ""
echo "=================================================="
echo " Setup completato!"
echo "=================================================="
echo "- Avvia dashboard standalone:"
echo "    uv run python -m newsagent.api.standalone --host 127.0.0.1 --port 8081"
echo "- Claude Code: rileva automaticamente .mcp.json nella cartella."
echo "- Codex CLI (~/.codex/config.toml):"
echo "    [mcp_servers.stocknews-agent]"
echo "    command = \"uv\""
echo "    args = [\"run\", \"--directory\", \"$REPO_DIR\", \"--quiet\", \"python\", \"-m\", \"newsagent.mcp\"]"
echo "    env = { NEWSAGENT_MCP_STANDALONE = \"1\" }"
echo "=================================================="
