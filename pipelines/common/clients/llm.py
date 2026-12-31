from __future__ import annotations

from langchain_google_genai import ChatGoogleGenerativeAI
from langchain_openai import ChatOpenAI

from pipelines.common.config import Settings, get_settings
from pipelines.common.failures import ConfigError

MAX_RETRIES = 2
GEMINI_MAX_ATTEMPTS = MAX_RETRIES + 1


def chat_model(role: str, *, max_tokens: int | None = None):
    settings = get_settings()
    if settings.chat_provider(role) == "openai":
        return _openai(settings, role, max_tokens)
    return _gemini(settings, role, max_tokens)


def _gemini(settings: Settings, role: str, max_tokens: int | None) -> ChatGoogleGenerativeAI:
    api_key = settings.google_api_key.get_secret_value()
    if not api_key:
        raise ConfigError("GOOGLE_API_KEY 가 비어 있다")

    return ChatGoogleGenerativeAI(
        model=settings.chat_model(role),
        google_api_key=api_key,
        max_output_tokens=max_tokens,
        thinking_level="minimal",
        timeout=settings.gemini_request_timeout,
        max_retries=GEMINI_MAX_ATTEMPTS,
    )


def _openai(settings: Settings, role: str, max_tokens: int | None) -> ChatOpenAI:
    api_key = settings.openai_api_key.get_secret_value()
    if not api_key:
        raise ConfigError("OPENAI_API_KEY 가 비어 있다")

    return ChatOpenAI(
        model=settings.chat_model(role),
        api_key=api_key,
        max_completion_tokens=max_tokens,
        reasoning_effort=settings.openai_reasoning_effort or None,
        timeout=settings.openai_request_timeout,
        max_retries=MAX_RETRIES,
    )
