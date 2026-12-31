from __future__ import annotations


class FailureRateExceeded(RuntimeError):
    """항목(종목·테마) 단위 실패가 임계치를 넘었다.

    응답 포맷 변경 등 전체 문제로 보고 태스크를 실패시킨다.
    """


class NonRetryableError(RuntimeError):
    """다시 실행해도 같은 답인 실패. 사람이 고쳐야 풀린다.

    dags/ 의 retry_policy(FAIL_FAST_POLICY)가 이 예외를 재시도 없이 실패시킨다. job 은 항목 단위
    except Exception 보다 앞에서 그대로 올린다.
    """


class AuthError(NonRetryableError):
    """인증 실패. 키가 틀렸거나 만료됐다.

    HTTP 401 뿐 아니라 LLM SDK 의 인증 오류, 200 응답의 본문으로도 오므로 HttpError 가 아니다.
    """


class ConfigError(NonRetryableError):
    """키·설정이 비어 있거나 잘못됐다."""


class EndpointGone(NonRetryableError):
    """외부 API 의 주소가 사라졌다(404). 코드의 URL 을 고치기 전에는 같은 답이다.

    404 가 항목 하나의 문제일 수 없는 호출(목록 API)에서만 던진다. 종목별 호출의 404 는 그 종목만
    없는 것일 수 있어 HttpError(NotFound) 로 두고 항목 단위 실패로 센다.
    """


class QuotaExceeded(NonRetryableError):
    """일·월 단위 호출 한도를 다 썼다. 한도가 다시 찰 때까지 같은 답이라 재시도로는 풀리지 않는다.

    초·분 단위 제한(429)은 여기가 아니라 Blocked 다. 그쪽은 잠시 뒤에 풀린다.
    """


class UpstreamDataMissing(NonRetryableError):
    """선행 DAG 가 채웠어야 할 데이터가 없다. 메시지에 먼저 돌릴 DAG 를 적는다."""


def check_failure_rate(failed: int, total: int, threshold: float = 0.1) -> None:
    if total and failed / total > threshold:
        raise FailureRateExceeded(f"실패율 {failed}/{total}이 임계치 {threshold:.0%}를 넘었다")
