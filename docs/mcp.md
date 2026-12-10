# Newsagent MCP

`newsagent.mcp` is a local `stdio` server for coding agents. It exposes the Newsagent feed,
topics, sources and scraper readiness without placing a credential in the agent configuration.

## Local development

Start the Newsagent stack, then configure the agent to run the following command from the
repository root:

```powershell
$env:NEWSAGENT_API_URL = "http://127.0.0.1:8081"
uv run python -m newsagent.mcp
```

The development stack deliberately permits its authenticated API routes without an API key. The
bridge uses that local-only mode and refuses non-loopback API URLs by default.

## Agent configuration

Use one of the following equivalent `stdio` entries. Replace `D:/newscraper` with the local
checkout path when needed.

### Codex

Add this to `~/.codex/config.toml`:

```toml
[mcp_servers.newsagent]
command = "uv"
args = ["run", "--project", "D:/newscraper", "python", "-m", "newsagent.mcp"]

[mcp_servers.newsagent.env]
NEWSAGENT_API_URL = "http://127.0.0.1:8081"
```

### Claude Code

Add this to the project `.mcp.json`:

```json
{
  "mcpServers": {
    "newsagent": {
      "command": "uv",
      "args": ["run", "--project", "D:/newscraper", "python", "-m", "newsagent.mcp"],
      "env": {"NEWSAGENT_API_URL": "http://127.0.0.1:8081"}
    }
  }
}
```

### Antigravity

Add the same `command`, `args` and `env` entry under `mcpServers.newsagent` in
`.agents/mcp_config.json`.

## Production boundary

Do not configure a public or remote Newsagent endpoint anonymously. If remote access is needed,
set `NEWSAGENT_MCP_ALLOW_REMOTE=1` only alongside managed authentication. The bridge accepts an
optional `NEWSAGENT_MCP_API_KEY` environment variable, held by the MCP process rather than in an
agent configuration; it is never returned by a tool or logged in errors.

## Tools

- `list_articles`
- `scraper_status`
- `list_topics`
- `get_topic`
- `list_sources`
- `create_topic` (requires explicit user intent)
- `stock_report` (works with HTTP API or standalone in-process when `NEWSAGENT_MCP_STANDALONE=1`)
- `stock_fundamentals` (point-in-time SEC EDGAR statements, TTM, Quality/Growth/Value factors)
- `stock_discuss` (interactive analysis and research expansion; supports `llm_model="ollama/..."` or `"lmstudio/..."`)
