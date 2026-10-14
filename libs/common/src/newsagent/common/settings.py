"""Service settings read from environment variables (and an optional .env file)."""

from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


def utcnow() -> datetime:
    """Default clock for all services (timezone-aware UTC)."""
    return datetime.now(UTC)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    env: Literal["dev", "prod"] = "dev"
    service_name: str = "newsagent"
    redis_url: str = "redis://localhost:6379/0"
    database_url: str = "postgresql+asyncpg://postgres@localhost:5432/newsagent"
    topics_path: Path = Path("config/topics.yaml")
    prompts_dir: Path = Path("config/prompts")
    llm_model: str = "anthropic/claude-haiku-4-5"
    llm_fallback_model: str | None = None
    llm_daily_budget_usd: float = 2.0
    llm_mock_response: str | None = None  # test/e2e only
    api_key: str = ""
    telegram_bot_token: str = ""
    telegram_chats: dict[str, str] = {}
    smtp_host: str = ""
    smtp_port: int = 587
    smtp_user: str = ""
    smtp_password: str = ""
    smtp_from: str = ""
    email_recipients: dict[str, str] = {}
    finnhub_api_key: str = ""
    http_timeout_s: float = 15
    # Outbound HTTP guard (netguard): max response size and dev-only host allowlist
    # (JSON list, e.g. NETGUARD_ALLOW_HOSTS='["mailpit"]'; ignored unless ENV=dev).
    http_max_bytes: int = 5_000_000
    netguard_allow_hosts: list[str] = []
    digest_output_dir: Path = Path("/data/digests")
    # Digest windows end this many minutes before "now" so late ingestions/enrichments settle.
    digest_lag_minutes: int = 15
    health_port: int = 8080


@lru_cache
def get_settings() -> Settings:
    return Settings()
