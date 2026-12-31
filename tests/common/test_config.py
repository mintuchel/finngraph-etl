from __future__ import annotations

import pytest
from pydantic import ValidationError

from pipelines.common import config
from pipelines.common.config import Settings
from pipelines.common.failures import ConfigError


def test_env_overrides_default(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@example:5432/x")
    monkeypatch.setenv("LOG_LEVEL", "DEBUG")

    settings = Settings()

    assert settings.database_url == "postgresql://u:p@example:5432/x"
    assert settings.log_level == "DEBUG"


def test_unknown_env_is_ignored(monkeypatch):
    monkeypatch.setenv("SOME_UNRELATED_KEY", "1")

    Settings()


def test_external_credentials(monkeypatch):
    monkeypatch.setenv("DART_API_KEY", "k")
    monkeypatch.setenv("KRX_ID", "id")
    monkeypatch.setenv("KRX_PW", "pw")

    settings = Settings()

    assert (settings.dart_api_key, settings.krx_id, settings.krx_pw) == ("k", "id", "pw")


def test_chat_model_falls_back_to_default_model(monkeypatch):
    monkeypatch.setenv("GEMINI_CHAT_MODEL", "default-model")
    monkeypatch.setenv("GEMINI_CLUSTER_TITLE_MODEL", "small-model")
    monkeypatch.setenv("GEMINI_SUMMARY_MODEL", "")

    settings = Settings()

    assert settings.chat_model("cluster_title") == "small-model"
    assert settings.chat_model("summary") == "default-model"


def test_chat_model_rejects_unknown_role_and_empty_model(monkeypatch):
    monkeypatch.setenv("GEMINI_CHAT_MODEL", "")
    monkeypatch.setenv("GEMINI_TRIPLES_MODEL", "")
    monkeypatch.setenv("OPENAI_TRIPLES_MODEL", "")
    settings = Settings()

    with pytest.raises(ValueError, match="역할"):
        settings.chat_model("nope")
    with pytest.raises(ConfigError, match="GEMINI_CHAT_MODEL"):
        settings.chat_model("triples")


def test_chat_model_uses_gemini_when_openai_role_model_is_empty(monkeypatch):
    monkeypatch.setenv("GEMINI_CHAT_MODEL", "gemini-3.5-flash-lite")
    monkeypatch.setenv("GEMINI_SUMMARY_MODEL", "")
    monkeypatch.setenv("OPENAI_SUMMARY_MODEL", "")
    settings = Settings()
    assert settings.chat_provider("summary") == "gemini"
    assert settings.chat_model("summary") == "gemini-3.5-flash-lite"


def test_openai_role_model_switches_provider_for_that_role_only(monkeypatch):
    monkeypatch.setenv("GEMINI_CHAT_MODEL", "default-model")
    monkeypatch.setenv("GEMINI_TRIPLES_MODEL", "gemini-triples")
    monkeypatch.setenv("OPENAI_TRIPLES_MODEL", "gpt-5.6-sol")
    monkeypatch.setenv("OPENAI_SUMMARY_MODEL", "")
    monkeypatch.setenv("GEMINI_SUMMARY_MODEL", "")

    settings = Settings()

    assert settings.chat_provider("triples") == "openai"
    assert settings.chat_model("triples") == "gpt-5.6-sol"
    assert settings.chat_provider("summary") == "gemini"
    assert settings.chat_model("summary") == "default-model"
    with pytest.raises(ValueError, match="역할"):
        settings.chat_provider("nope")


def test_theme_hot_count_from_env(monkeypatch):
    monkeypatch.setenv("THEME_HOT_COUNT", "3")
    assert Settings().theme_hot_count == 3


def test_no_defaults_every_key_is_required():
    """코드에 기본값이 없다 — .env 없이, 환경변수 없이 만들면 모든 키가 빠졌다고 실패한다."""
    with pytest.raises(ValidationError) as info:
        Settings(_env_file=None)
    missing = {err["loc"][0] for err in info.value.errors() if err["type"] == "missing"}
    assert missing == {field.validation_alias for field in Settings.model_fields.values()}


def test_env_example_lists_every_key():
    """.env.example 은 설정의 모든 키를 빠짐없이, 같은 순서로 적는다."""
    keys = [
        line.split("=", 1)[0]
        for line in (config.ENV_FILE.parent / ".env.example").read_text().splitlines()
        if line and not line.startswith("#")
    ]
    aliases = [field.validation_alias for field in Settings.model_fields.values()]
    assert [k for k in keys if k in aliases] == aliases


def test_env_example_is_a_complete_env_file(monkeypatch):
    """.env.example 을 그대로 .env 로 복사하면 설정이 만들어진다."""
    for key in Settings.model_fields.values():
        monkeypatch.delenv(key.validation_alias, raising=False)
    Settings(_env_file=config.ENV_FILE.parent / ".env.example")


def test_get_settings_names_missing_keys(monkeypatch):
    monkeypatch.setattr(Settings, "model_config", {**Settings.model_config, "env_file": None})
    monkeypatch.delenv("THEME_HOT_COUNT", raising=False)
    config.get_settings.cache_clear()
    try:
        with pytest.raises(ConfigError, match="THEME_HOT_COUNT"):
            config.get_settings()
    finally:
        config.get_settings.cache_clear()


def test_neo4j_settings_from_env(monkeypatch):
    monkeypatch.setenv("NEO4J_URI", "bolt://example:7687")
    monkeypatch.setenv("NEO4J_USER", "neo4j")
    monkeypatch.setenv("NEO4J_PASSWORD", "pw-12345678")
    settings = Settings()
    assert settings.neo4j_uri == "bolt://example:7687"
    assert settings.neo4j_user == "neo4j"
    assert settings.neo4j_password.get_secret_value() == "pw-12345678"
