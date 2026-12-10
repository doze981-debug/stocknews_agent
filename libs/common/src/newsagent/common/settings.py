"""Service settings read from environment variables (and an optional .env file)."""

import ipaddress
import re
import socket
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

MIN_FEEDBACK_SECRET_LEN = 32
_INTERNAL_HOST_RE = re.compile(
    r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)*$"
)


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
    # Optional endpoint for a self-hosted LiteLLM provider (for example Ollama).
    llm_api_base: str | None = None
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
    # Internal compose services (exact host:port pairs, JSON list) that may use private IPs and
    # non-80/443 ports, in ALL environments; everything else about those hosts stays blocked.
    netguard_internal_services: list[str] = ["rsshub:1200"]
    health_port: int = 8080
    # Topic manager
    admin_api_key: str = ""  # bootstraps the admin user when no user exists
    # In development, the local dashboard may use the existing admin without an API key.
    # This is ignored when ENV=prod.
    local_dashboard_access: bool = False
    feedback_secret: str = ""  # HMAC key for signed feedback links (required in prod)
    public_base_url: str = "http://localhost:8080"
    sec_user_agent: str = ""  # SEC EDGAR requires a descriptive User-Agent with contact
    crossref_mailto: str = ""
    # Report windows end this many minutes before the scheduled time, so late ingestions and
    # enrichments settle before the cut-off (spec 6.4).
    report_lag_minutes: int = 15
    llm_est_cost_per_call_usd: float = 0.002

    @field_validator("netguard_internal_services")
    @classmethod
    def _internal_services(cls, values: list[str]) -> list[str]:
        out: list[str] = []
        for raw in values:
            entry = raw.strip().lower()
            host, sep, port = entry.rpartition(":")
            if not sep or not port.isdigit() or not 1 <= int(port) <= 65535:
                raise ValueError(f"NETGUARD_INTERNAL_SERVICES entry {raw!r}: expected host:port")
            if not _INTERNAL_HOST_RE.fullmatch(host):
                raise ValueError(f"NETGUARD_INTERNAL_SERVICES entry {raw!r}: invalid host")
            try:
                ipaddress.ip_address(host)
            except ValueError:
                pass
            else:
                raise ValueError(
                    f"NETGUARD_INTERNAL_SERVICES entry {raw!r}: IP literal not allowed"
                )
            try:  # legacy forms too: 0x7f000001, 0x7f.1, 0177.0.0.1, 127.1, 2130706433
                socket.inet_aton(host)
            except OSError:
                pass
            else:
                raise ValueError(
                    f"NETGUARD_INTERNAL_SERVICES entry {raw!r}: IP literal not allowed"
                )
            out.append(f"{host}:{int(port)}")
        return out

    def llm_mock_problems(self) -> list[str]:
        """LLM_MOCK_RESPONSE is a test/e2e switch: with ENV=prod it would replace every LLM call
        with a canned answer, so services that call the LLM refuse to start."""
        if self.env == "prod" and self.llm_mock_response:
            return ["LLM_MOCK_RESPONSE must be empty when ENV=prod"]
        return []

    def require_no_llm_mock_in_prod(self) -> None:
        if problems := self.llm_mock_problems():
            raise RuntimeError("; ".join(problems))

    def public_base_url_problems(self) -> list[str]:
        """With ENV=prod PUBLIC_BASE_URL builds the feedback links in report emails: it must
        be a public https URL, never empty or localhost (the links would all be dead)."""
        if self.env != "prod":
            return []
        parts = urlsplit(self.public_base_url.strip())
        host = (parts.hostname or "").lower()
        if parts.scheme != "https" or not host or host in _LOCAL_HOSTS or _is_loopback(host):
            return ["PUBLIC_BASE_URL must be a public https:// URL (not localhost) when ENV=prod"]
        return []

    def validate_prod(self) -> list[str]:
        """Configuration problems that must stop the API from starting when ENV=prod."""
        problems: list[str] = []
        if self.env != "prod":
            return problems
        problems.extend(self.llm_mock_problems())
        problems.extend(self.public_base_url_problems())
        if not self.feedback_secret:
            problems.append("FEEDBACK_SECRET must be set when ENV=prod")
        elif len(self.feedback_secret) < MIN_FEEDBACK_SECRET_LEN:
            problems.append(
                f"FEEDBACK_SECRET must be at least {MIN_FEEDBACK_SECRET_LEN} characters "
                "when ENV=prod"
            )
        return problems


_LOCAL_HOSTS = frozenset({"localhost", "localhost.localdomain", "0.0.0.0"})


def _is_loopback(host: str) -> bool:
    if host.endswith(".localhost"):
        return True
    try:
        ip = ipaddress.ip_address(host.strip("[]"))
    except ValueError:
        return False
    return ip.is_loopback or ip.is_unspecified


@lru_cache
def get_settings() -> Settings:
    return Settings()
