from __future__ import annotations

import logging
import random
import re
import time
from collections.abc import Iterator
from contextlib import contextmanager

import requests
from requests_ratelimiter import LimiterSession

from pipelines.common.failures import AuthError, EndpointGone
from pipelines.common.logging import get_logger

logger = get_logger(__name__)

HEADERS = {"User-Agent": "Mozilla/5.0"}
TIMEOUT = 30
DEFAULT_PER_SECOND = 2.0

MAX_ATTEMPTS = 4
RETRY_STATUS = {408, 429, 500, 502, 503, 504, 529}
MAX_RETRY_WAIT = 60
JITTER_RATIO = 0.5
NOT_FOUND_STATUS = {404, 410}
BLOCKED_STATUS = {403, 429}
AUTH_STATUS = {401}

_QUERY = re.compile(r"\?[^\s'\")]*")


def _strip_query(text: str) -> str:
    """DART는 crtfc_key를 쿼리로 받는다. 에러·로그에 URL이 실리면 키가 남는다."""
    return _QUERY.sub("", text)


class _StripQueryFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.msg, record.args = _strip_query(record.getMessage()), None
        return True


logging.getLogger("urllib3.connectionpool").addFilter(_StripQueryFilter())


class HttpError(RuntimeError):
    """요청 실패. 메시지에 상태 코드(또는 예외 이름)와 쿼리를 뗀 URL이 실린다."""

    status: int | None = None


class Blocked(HttpError):
    """재시도 뒤에도 403·429. 계속 두드리면 차단이 길어지므로 job은 그 자리에서 멈춘다."""


class NotFound(HttpError):
    """404·410. 항목 하나(없는 종목)의 문제일 수도, 엔드포인트가 사라진 것일 수도 있다.

    어느 쪽인지는 호출한 쪽이 안다. 그래서 여기서는 재시도 대상인 HttpError 로 두고, 404 가
    항목 문제일 수 없는 호출(목록 API)이 EndpointGone 으로 바꿔 올린다.
    """


def _error(response: requests.Response) -> HttpError | AuthError:
    message = f"{response.status_code} {_strip_query(response.url)}"
    if response.status_code in AUTH_STATUS:
        return AuthError(message)
    if response.status_code in BLOCKED_STATUS:
        error: HttpError = Blocked(message)
    elif response.status_code in NOT_FOUND_STATUS:
        error = NotFound(message)
    else:
        error = HttpError(message)
    error.status = response.status_code
    return error


@contextmanager
def endpoint_must_exist(fix: str) -> Iterator[None]:
    """목록·단일 파일 API 호출을 감싼다. 404·410 을 EndpointGone 으로 바꿔 재시도 없이 실패시킨다.

    이런 호출의 404 는 항목 하나가 없는 것일 수 없다. 주소가 바뀐 것이라 코드를 고치기 전에는 같은
    답이다. fix 에는 고칠 파일을 적는다. 종목·기사별 호출에는 쓰지 않는다.
    """
    try:
        yield
    except NotFound as exc:
        raise EndpointGone(f"{exc} — 외부 API 주소가 바뀌었다. {fix} 의 URL 을 고친다") from exc


def _retry_after(response: requests.Response | None) -> int | None:
    """서버가 준 Retry-After(초). 없거나 초 단위 숫자가 아니면(HTTP 날짜) None."""
    value = response.headers.get("Retry-After", "") if response is not None else ""
    return int(value) if value.isdigit() else None


def _retry_wait(attempt: int, response: requests.Response | None) -> float:
    """서버가 Retry-After(초)를 주면 그 값을, 없으면 1초·2초·4초에 jitter 를 더한 값을 기다린다."""
    retry_after = _retry_after(response)
    if retry_after is not None:
        return retry_after
    base = 2 ** (attempt - 1)
    return base + random.uniform(0, base * JITTER_RATIO)


class HttpClient:
    """요청 사이에 간격을 두고 한 번에 하나씩 호출하는 동기 HTTP 클라이언트.

    per_second=2면 요청 사이를 0.5초씩 띄운다(몰아서 2개 보내고 쉬지 않는다). 재시도도 같은
    간격 제한을 거친다. 간격은 호스트별로 센다.
    프로세스 안에서만 걸리는 제한이다. 태스크마다 프로세스가 따로라 태스크 사이에는 합산되지
    않는다. mapped task처럼 같은 호스트를 동시에 칠 수 있는 곳은 DAG 쪽에서 동시 실행 수를 막는다.

    태스크마다 별개 프로세스라 세션을 태스크 단위로 만들고 닫는다. `with HttpClient() as client:`
    """

    def __init__(self, per_second: float = DEFAULT_PER_SECOND) -> None:
        self._session = LimiterSession(per_second=per_second, burst=1 / per_second)
        self._session.headers.update(HEADERS)

    def get_bytes(self, url: str, params: dict | None = None, headers: dict | None = None) -> bytes:
        return self._get(url, params, headers).content

    def get_text(self, url: str, params: dict | None = None, headers: dict | None = None) -> str:
        return self.get_bytes(url, params, headers).decode("utf-8", errors="replace")

    def get_json(self, url: str, params: dict | None = None, headers: dict | None = None):
        return self._get(url, params, headers).json()

    def _get(self, url: str, params: dict | None, headers: dict | None = None) -> requests.Response:
        for attempt in range(1, MAX_ATTEMPTS + 1):
            response = None
            final = False
            try:
                response = self._session.get(url, params=params, headers=headers, timeout=TIMEOUT)
            except requests.exceptions.SSLError as exc:
                error = HttpError(f"{type(exc).__name__}: {_strip_query(str(exc))}")
                final = True
            except (requests.ConnectionError, requests.Timeout) as exc:
                error = HttpError(f"{type(exc).__name__}: {_strip_query(str(exc))}")
            except requests.RequestException as exc:
                raise HttpError(f"{type(exc).__name__}: {_strip_query(str(exc))}") from None
            else:
                if response.ok:
                    return response
                error = _error(response)
                if response.status_code not in RETRY_STATUS:
                    raise error

            if final or attempt == MAX_ATTEMPTS:
                raise error
            if (_retry_after(response) or 0) > MAX_RETRY_WAIT:
                raise error
            wait = _retry_wait(attempt, response)
            logger.warning("재시도 %d/%d (%.0fs 뒤): %s", attempt, MAX_ATTEMPTS - 1, wait, error)
            time.sleep(wait)
        raise AssertionError("unreachable")

    def close(self) -> None:
        self._session.close()

    def __enter__(self) -> HttpClient:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
