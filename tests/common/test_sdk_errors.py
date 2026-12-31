"""LLM·jev SDK 오류 가운데 다시 불러도 같은 답인 것만 NonRetryableError 로 바뀌는지."""

from __future__ import annotations

import httpx
import pytest
from langchain_core.exceptions import (
    ModelAuthenticationError,
    ModelInvalidRequestError,
    ModelNotFoundError,
    ModelPermissionDeniedError,
    ModelRateLimitError,
)

from pipelines.common.clients.sdk_errors import non_retryable_error, reraise_non_retryable
from pipelines.common.failures import AuthError, ConfigError, NonRetryableError, QuotaExceeded


class _StatusError(Exception):
    """openai(status_code)·typesafe_sdk(status) 오류 흉내."""

    def __init__(self, message: str = "boom", **attrs):
        super().__init__(message)
        for name, value in attrs.items():
            setattr(self, name, value)


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (ModelAuthenticationError("bad key"), AuthError),
        (ModelPermissionDeniedError("no access"), AuthError),
        (ModelNotFoundError("no such model"), ConfigError),
        (_StatusError(status_code=401), AuthError),
        (_StatusError(status_code=403), AuthError),
        (_StatusError(status_code=402), AuthError),
        (_StatusError(status_code=404), ConfigError),
        (_StatusError(status=401), AuthError),
        (_StatusError(status=404), ConfigError),
        (_StatusError(status_code=429, code="insufficient_quota"), QuotaExceeded),
        (ModelInvalidRequestError("400 INVALID_ARGUMENT: API key not valid."), AuthError),
        (_StatusError("reason: API_KEY_INVALID", code=400), AuthError),
    ],
)
def test_non_retryable_sdk_errors_are_converted(exc, expected):
    converted = non_retryable_error(exc)

    assert type(converted) is expected
    assert type(exc).__name__ in str(converted)


@pytest.mark.parametrize(
    "exc",
    [
        ModelRateLimitError("slow down"),
        ModelInvalidRequestError("bad input"),
        _StatusError(status_code=429),
        _StatusError(status_code=429, code="rate_limit_exceeded"),
        _StatusError(status_code=400),
        _StatusError(status_code=422),
        _StatusError(status_code=500),
        _StatusError(status="PERMISSION_DENIED"),
        ValueError("출력이 규칙을 어김"),
        TimeoutError(),
    ],
)
def test_other_errors_stay_as_item_failures(exc):
    assert non_retryable_error(exc) is None


def test_status_is_read_from_the_cause():
    wrapper = RuntimeError("Error calling model")
    wrapper.__cause__ = _StatusError(code=402, status="PAYMENT_REQUIRED")

    assert type(non_retryable_error(wrapper)) is AuthError


def test_real_openai_errors_are_converted():
    import openai

    def error(cls, status, body=None):
        response = httpx.Response(status, request=httpx.Request("POST", "https://api.openai.com"))
        return cls("message", response=response, body=body)

    assert type(non_retryable_error(error(openai.AuthenticationError, 401))) is AuthError
    assert type(non_retryable_error(error(openai.NotFoundError, 404))) is ConfigError
    assert (
        non_retryable_error(error(openai.RateLimitError, 429, {"code": "rate_limit_exceeded"}))
        is None
    )


@pytest.mark.parametrize(
    "body",
    [
        {"code": "credit_balance_exhausted"},
        {"code": "organization_spend_limit_exceeded"},
        {"code": "project_spend_limit_exceeded"},
        {"code": "api_key_spend_limit_exceeded"},
        {"code": "organization_usage_limit_exceeded"},
        {"code": "insufficient_quota"},
        {"code": "some_new_limit", "type": "insufficient_quota"},
    ],
)
def test_openai_exhausted_quota_is_told_apart_from_rate_limit(body):
    import openai

    response = httpx.Response(429, request=httpx.Request("POST", "https://api.openai.com"))
    exc = openai.RateLimitError("message", response=response, body=body)

    assert type(non_retryable_error(exc)) is QuotaExceeded


def test_reraise_non_retryable_converts_and_keeps_the_cause():
    original = ModelAuthenticationError("bad key")

    with pytest.raises(AuthError) as info, reraise_non_retryable():
        raise original

    assert info.value.__cause__ is original


def test_reraise_non_retryable_leaves_other_errors_alone():
    with pytest.raises(ValueError), reraise_non_retryable():
        raise ValueError("x")

    already = NonRetryableError("x")
    with pytest.raises(NonRetryableError) as info, reraise_non_retryable():
        raise already
    assert info.value is already
