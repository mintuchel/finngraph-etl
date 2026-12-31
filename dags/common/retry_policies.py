"""task 재시도 정책. 무엇을 언제 던지는지는 docs/exceptions.md 참고."""

from datetime import timedelta

from airflow.sdk import ExceptionRetryPolicy, RetryAction, RetryRule

from pipelines.common.failures import NonRetryableError

FAIL_FAST_POLICY = ExceptionRetryPolicy(
    rules=[
        RetryRule(
            exception=NonRetryableError,
            action=RetryAction.FAIL,
            reason="NonRetryableError: 다시 실행해도 같은 답이다",
        ),
    ],
)

DEFAULT_RETRY_POLICY = {
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "retry_policy": FAIL_FAST_POLICY,
}

DB_RETRY_POLICY = {"retries": 2, "retry_delay": timedelta(minutes=1)}

CRAWLING_RETRY_POLICY = {
    "retries": 2,
    "retry_delay": timedelta(minutes=15),
    "retry_exponential_backoff": 2.0,
    "max_retry_delay": timedelta(hours=1),
}

API_RETRY_POLICY = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": 2.0,
    "max_retry_delay": timedelta(minutes=15),
}

LLM_RETRY_POLICY = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": 2.0,
    "max_retry_delay": timedelta(minutes=15),
}
