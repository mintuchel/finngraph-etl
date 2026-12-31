"""FAIL_FAST_POLICY — NonRetryableError 만 즉시 실패시키고, 모든 task 에 빠짐없이 적용됐는지."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.sdk import ExceptionRetryPolicy, RetryAction  # noqa: E402

from dags.common.retry_policies import DEFAULT_RETRY_POLICY, FAIL_FAST_POLICY  # noqa: E402
from pipelines.common.clients.http import Blocked  # noqa: E402
from pipelines.common.failures import (  # noqa: E402
    AuthError,
    ConfigError,
    EndpointGone,
    FailureRateExceeded,
    NonRetryableError,
    QuotaExceeded,
    UpstreamDataMissing,
)

DAGS_DIR = Path(__file__).resolve().parents[2] / "dags"

NO_RETRY_DAGS = {"health_check"}


def _decide(policy, error: BaseException):
    return policy.evaluate(exception=error, try_number=1, max_tries=2)


@pytest.mark.parametrize(
    "error",
    [NonRetryableError, AuthError, ConfigError, EndpointGone, QuotaExceeded, UpstreamDataMissing],
)
def test_non_retryable_error_fails_without_retry(error):
    decision = _decide(FAIL_FAST_POLICY, error("GOOGLE_API_KEY 가 비어 있다"))

    assert decision.action is RetryAction.FAIL
    assert "NonRetryableError" in decision.reason


@pytest.mark.parametrize("error", [Blocked, FailureRateExceeded, RuntimeError, ValueError])
def test_other_errors_follow_standard_retry(error):
    decision = _decide(FAIL_FAST_POLICY, error("일시 장애"))

    assert decision.action is RetryAction.DEFAULT


def test_policy_survives_dag_serialization():
    """워커는 직렬화된 DAG 에서 정책을 되살린다. 예외 클래스가 경로로 바뀌어도 같은 판정이어야 한다."""
    restored = ExceptionRetryPolicy.deserialize(FAIL_FAST_POLICY.serialize())

    assert _decide(restored, AuthError("키 만료")).action is RetryAction.FAIL
    assert _decide(restored, RuntimeError("일시 장애")).action is RetryAction.DEFAULT


def test_default_args_carry_the_policy():
    assert DEFAULT_RETRY_POLICY["retry_policy"] is FAIL_FAST_POLICY


def test_every_task_has_fail_fast_policy():
    """@task(**정책) 이 retries 를 덮어써도 default_args 의 retry_policy 는 남아야 한다."""
    missing = [
        f"{dag.dag_id}.{task.task_id}"
        for dag in _dags().values()
        if dag.dag_id not in NO_RETRY_DAGS
        for task in dag.task_dict.values()
        if task.retry_policy is not FAIL_FAST_POLICY
    ]

    assert missing == []


def _dags():
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS_DIR))
    assert bag.import_errors == {}
    return bag.dags
