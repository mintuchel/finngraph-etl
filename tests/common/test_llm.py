from __future__ import annotations

import pytest
from pydantic import SecretStr

from pipelines.common.clients import llm
from pipelines.common.failures import ConfigError


class _Settings:
    gemini_request_timeout = 42
    openai_request_timeout = 43

    def __init__(self, provider: str, api_key: str = "key", effort: str = "low"):
        self._provider = provider
        self.google_api_key = SecretStr(api_key if provider == "gemini" else "")
        self.openai_api_key = SecretStr(api_key if provider == "openai" else "")
        self.openai_reasoning_effort = effort

    def chat_provider(self, role: str) -> str:
        return self._provider

    def chat_model(self, role: str) -> str:
        return f"{role}-model"


class _FakeGemini:
    def __init__(self, **kwargs):
        self.kwargs = kwargs


class _FakeOpenAI:
    def __init__(self, **kwargs):
        self.kwargs = kwargs


@pytest.fixture(autouse=True)
def _fake_sdks(monkeypatch):
    monkeypatch.setattr(llm, "ChatGoogleGenerativeAI", _FakeGemini)
    monkeypatch.setattr(llm, "ChatOpenAI", _FakeOpenAI)


def _use(monkeypatch, settings: _Settings) -> None:
    monkeypatch.setattr(llm, "get_settings", lambda: settings)


def test_chat_model_builds_gemini_model_for_role(monkeypatch):
    _use(monkeypatch, _Settings("gemini"))

    model = llm.chat_model("summary", max_tokens=256)

    assert isinstance(model, _FakeGemini)
    assert model.kwargs == {
        "model": "summary-model",
        "google_api_key": "key",
        "max_output_tokens": 256,
        "thinking_level": "minimal",
        "timeout": 42,
        "max_retries": llm.MAX_RETRIES + 1,
    }


def test_chat_model_builds_openai_model_for_role(monkeypatch):
    _use(monkeypatch, _Settings("openai"))

    model = llm.chat_model("triples", max_tokens=256)

    assert isinstance(model, _FakeOpenAI)
    assert model.kwargs == {
        "model": "triples-model",
        "api_key": "key",
        "max_completion_tokens": 256,
        "reasoning_effort": "low",
        "timeout": 43,
        "max_retries": llm.MAX_RETRIES,
    }


def test_openai_reasoning_effort_is_none_when_empty(monkeypatch):
    _use(monkeypatch, _Settings("openai", effort=""))

    model = llm.chat_model("triples")

    assert model.kwargs["reasoning_effort"] is None
    assert model.kwargs["max_completion_tokens"] is None


@pytest.mark.parametrize(
    ("provider", "key_name"), [("gemini", "GOOGLE_API_KEY"), ("openai", "OPENAI_API_KEY")]
)
def test_chat_model_requires_api_key(monkeypatch, provider, key_name):
    _use(monkeypatch, _Settings(provider, api_key=""))

    with pytest.raises(ConfigError, match=key_name):
        llm.chat_model("summary")
