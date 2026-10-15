import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from newsagent.common.settings import Settings, get_settings, utcnow


@pytest.fixture(autouse=True)
def _clean(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)  # no stray .env
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def test_defaults():
    s = Settings()
    assert s.env == "dev"
    assert s.health_port == 8080
    assert s.llm_daily_budget_usd == 2.0
    assert s.llm_fallback_model is None
    assert s.llm_mock_response is None
    assert s.topics_path == Path("config/topics.yaml")
    assert s.telegram_chats == {}
    assert s.smtp_port == 587


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("TELEGRAM_CHATS", '{"me":"123"}')
    monkeypatch.setenv("EMAIL_RECIPIENTS", json.dumps({"a": "a@x.io"}))
    monkeypatch.setenv("REDIS_URL", "redis://r:1/2")
    monkeypatch.setenv("HEALTH_PORT", "9090")
    monkeypatch.setenv("ENV", "prod")
    s = Settings()
    assert s.telegram_chats == {"me": "123"}
    assert s.email_recipients == {"a": "a@x.io"}
    assert s.redis_url == "redis://r:1/2"
    assert s.health_port == 9090
    assert s.env == "prod"


def test_get_settings_cached(monkeypatch):
    assert get_settings() is get_settings()
    monkeypatch.setenv("SERVICE_NAME", "x")
    assert get_settings().service_name == "newsagent"
    get_settings.cache_clear()
    assert get_settings().service_name == "x"


def test_utcnow_aware():
    n = utcnow()
    assert n.tzinfo is not None and n.utcoffset() == timedelta(0)
    assert abs(datetime.now(UTC) - n) < timedelta(seconds=5)


def test_topic_manager_defaults():
    s = Settings()
    assert s.admin_api_key == "" and s.feedback_secret == ""
    assert s.public_base_url == "http://localhost:8080"
    assert s.sec_user_agent == "" and s.crossref_mailto == ""
    assert s.report_lag_minutes == 15
    assert s.llm_est_cost_per_call_usd == 0.002


def test_validate_prod():
    assert Settings(env="dev").validate_prod() == []
    problems = Settings(env="prod").validate_prod()
    assert any("FEEDBACK_SECRET" in p for p in problems)
    ok_url = {"public_base_url": "https://news.example.com"}
    assert Settings(env="prod", feedback_secret="x" * 32, **ok_url).validate_prod() == []
    short = Settings(env="prod", feedback_secret="x" * 31).validate_prod()
    assert any("32" in p for p in short)
    assert Settings(env="dev", feedback_secret="short").validate_prod() == []


def test_validate_prod_rejects_llm_mock():
    ok = {"env": "prod", "feedback_secret": "x" * 32, "public_base_url": "https://n.example.com"}
    problems = Settings(**ok, llm_mock_response='{"x": 1}').validate_prod()
    assert any("LLM_MOCK_RESPONSE" in p for p in problems)
    assert Settings(**ok, llm_mock_response="").validate_prod() == []
    assert Settings(env="dev", llm_mock_response='{"x": 1}').validate_prod() == []
    with pytest.raises(RuntimeError, match="LLM_MOCK_RESPONSE"):
        Settings(env="prod", llm_mock_response="m").require_no_llm_mock_in_prod()
    Settings(env="dev", llm_mock_response="m").require_no_llm_mock_in_prod()


@pytest.mark.parametrize(
    "url",
    [
        "",
        "http://localhost:8080",
        "https://localhost",
        "https://127.0.0.1:8443",
        "https://[::1]/",
        "https://0.0.0.0",
        "http://news.example.com",
        "news.example.com",
        "https://api.localhost",
    ],
)
def test_validate_prod_rejects_bad_public_base_url(url):
    s = Settings(env="prod", feedback_secret="x" * 32, public_base_url=url)
    assert any("PUBLIC_BASE_URL" in p for p in s.validate_prod())
    assert Settings(env="dev", public_base_url=url).validate_prod() == []


def test_validate_prod_accepts_public_https_base_url():
    s = Settings(env="prod", feedback_secret="x" * 32, public_base_url="https://news.example.com")
    assert s.validate_prod() == []
