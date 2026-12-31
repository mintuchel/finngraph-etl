"""LLM·jev SDK 오류 가운데 다시 불러도 같은 답인 것을 NonRetryableError 로 바꾼다.

SDK 를 부르는 자리를 reraise_non_retryable() 로 감싼다. 바뀐 예외는 항목 단위 except Exception 보다
앞의 except NonRetryableError 를 타고 올라가 task 를 재시도 없이 실패시킨다. 여기서 바꾸지 않는
오류(400·422, 재시도 뒤에도 남은 429·5xx)는 그대로 올라가 항목 실패로 세어진다.

SDK 를 import 하지 않고 오류의 모양으로 판단한다. OpenAI 와 Gemini 는 LangChain 의 ModelError
하위 클래스로, typesafe_sdk(jev)는 status 정수로 알린다.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from pipelines.common.failures import AuthError, ConfigError, NonRetryableError, QuotaExceeded

AUTH_STATUS = {401, 402, 403}
MODEL_NOT_FOUND_STATUS = 404
QUOTA_EXHAUSTED_TYPE = "insufficient_quota"
QUOTA_EXHAUSTED_CODES = {
    QUOTA_EXHAUSTED_TYPE,
    "credit_balance_exhausted",
    "organization_spend_limit_exceeded",
    "project_spend_limit_exceeded",
    "api_key_spend_limit_exceeded",
    "organization_usage_limit_exceeded",
}

INVALID_KEY_MARKERS = ("API_KEY_INVALID", "API key not valid", "API key expired")

_AUTH_CLASSES = {"ModelAuthenticationError", "ModelPermissionDeniedError"}
_NOT_FOUND_CLASSES = {"ModelNotFoundError"}


def _status(exc: BaseException) -> int | None:
    """오류에 실린 HTTP 상태 코드. openai 는 status_code, typesafe_sdk 는 status, google 은 code."""
    for name in ("status_code", "status", "code"):
        value = getattr(exc, name, None)
        if isinstance(value, int) and not isinstance(value, bool):
            return value
    return None


def _quota_exhausted(exc: BaseException) -> bool:
    return (
        getattr(exc, "code", None) in QUOTA_EXHAUSTED_CODES
        or getattr(exc, "type", None) == QUOTA_EXHAUSTED_TYPE
    )


def _classify(exc: BaseException) -> type[NonRetryableError] | None:
    names = {cls.__name__ for cls in type(exc).__mro__}
    status = _status(exc)
    if names & _AUTH_CLASSES or status in AUTH_STATUS:
        return AuthError
    if any(marker in str(exc) for marker in INVALID_KEY_MARKERS):
        return AuthError
    if names & _NOT_FOUND_CLASSES or status == MODEL_NOT_FOUND_STATUS:
        return ConfigError
    if status == 429 and _quota_exhausted(exc):
        return QuotaExceeded
    return None


def non_retryable_error(exc: BaseException) -> NonRetryableError | None:
    """exc 가 다시 불러도 같은 답인 SDK 오류면 바꿔 던질 예외를, 아니면 None 을 돌려준다.

    SDK 가 원래 오류를 감싸 올리는 경우가 있어 원인(__cause__)도 한 단계 본다.
    """
    for candidate in (exc, exc.__cause__):
        if candidate is None:
            continue
        kind = _classify(candidate)
        if kind is not None:
            return kind(f"{type(exc).__name__}: {exc}")
    return None


@contextmanager
def reraise_non_retryable() -> Iterator[None]:
    """감싼 SDK 호출의 인증·권한·결제·한도 소진·모델 이름 오류를 NonRetryableError 로 올린다."""
    try:
        yield
    except NonRetryableError:
        raise
    except Exception as exc:
        converted = non_retryable_error(exc)
        if converted is None:
            raise
        raise converted from exc
