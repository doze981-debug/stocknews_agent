"""Service settings read from environment variables (and an optional .env file)."""

from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict

MIN_FEEDBACK_SECRET_LEN = 32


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
    health_port: int = 8080
    # Topic manager
    admin_api_key: str = ""  # bootstraps the admin user when no user exists
    feedback_secret: str = ""  # HMAC key for signed feedback links (required in prod)
    public_base_url: str = "http://localhost:8080"
    sec_user_agent: str = ""  # SEC EDGAR requires a descriptive User-Agent with contact
    crossref_mailto: str = ""
    # Report windows end this many minutes before the scheduled time, so late ingestions and
    # enrichments settle before the cut-off (spec 6.4).
    report_lag_minutes: int = 15
    llm_est_cost_per_call_usd: float = 0.002

    def validate_prod(self) -> list[str]:
        """Configuration problems that must stop the API from starting when ENV=prod."""
        problems: list[str] = []
        if self.env != "prod":
            return problems
        if not self.feedback_secret:
            problems.append("FEEDBACK_SECRET must be set when ENV=prod")
        elif len(self.feedback_secret) < MIN_FEEDBACK_SECRET_LEN:
            problems.append(
                f"FEEDBACK_SECRET must be at least {MIN_FEEDBACK_SECRET_LEN} characters "
                "when ENV=prod"
            )
        return problems


@lru_cache
def get_settings() -> Settings:
    return Settings()
