"""OpenDART REST 호출.

OpenDartReader 대신 직접 호출한다. 라이브러리는 오류 status를 print만 하고 빈 결과를
돌려줘서, 일 한도 초과(020)가 "데이터 없음"처럼 보인다.
"""

from __future__ import annotations

from xml.etree import ElementTree

from pipelines.common.clients.http import HttpClient, endpoint_must_exist
from pipelines.common.failures import AuthError, NonRetryableError, QuotaExceeded

BASE_URL = "https://opendart.fss.or.kr/api"
STATUS_OK = "000"
STATUS_NO_DATA = "013"
ANNUAL_REPORT = "11011"
MAX_CORPS_PER_CALL = 100


KEY_STATUS = {"010", "011", "012", "901"}
STATUS_LIMIT_EXCEEDED = "020"
BAD_REQUEST_STATUS = {"021", "100", "101"}
STATUS_MAINTENANCE = "800"


class DartError(RuntimeError):
    """호출 하나의 실패(파일 없음 014, 정의되지 않은 오류 900 등). 항목 실패로 센다."""


class DartUnavailable(RuntimeError):
    """DART 가 점검 중이다(800). 남은 호출도 같은 답이므로 job 을 멈추고 Airflow 재시도에 맡긴다.

    DartError 가 아니다. 항목 단위 실패로 세지 않고 그대로 올린다.
    """


def raise_for_status(status: str | None, message: str | None) -> None:
    """정상(000)과 데이터 없음(013)이 아닌 status 를 뜻에 맞는 예외로 바꿔 던진다."""
    if status in (STATUS_OK, STATUS_NO_DATA):
        return
    text = f"DART {status}: {message}"
    if status in KEY_STATUS:
        raise AuthError(f"{text} (DART_API_KEY 확인)")
    if status == STATUS_LIMIT_EXCEEDED:
        raise QuotaExceeded(text)
    if status in BAD_REQUEST_STATUS:
        raise NonRetryableError(f"{text} (pipelines/companies/extractors/dart.py 의 요청 확인)")
    if status == STATUS_MAINTENANCE:
        raise DartUnavailable(text)
    raise DartError(text)


def fetch_corp_code_zip(client: HttpClient, api_key: str) -> bytes:
    """고유번호 zip. 오류면 zip 대신 status 가 든 XML 이 200 으로 오므로 status 를 읽어 던진다."""
    with endpoint_must_exist("pipelines/companies/extractors/dart.py"):
        body = client.get_bytes(f"{BASE_URL}/corpCode.xml", {"crtfc_key": api_key})
    if not body.startswith(b"PK"):
        try:
            result = ElementTree.fromstring(body)
        except ElementTree.ParseError:
            return body
        status = result.findtext("status")
        if status:
            raise_for_status(status.strip(), result.findtext("message"))
    return body


def fetch_multi_accounts(
    client: HttpClient, api_key: str, corp_codes: list[str], year: int
) -> list[dict]:
    """다중회사 주요계정(사업보고서). 데이터 없음(013)은 빈 리스트, 그 외는 raise_for_status."""
    if len(corp_codes) > MAX_CORPS_PER_CALL:
        raise ValueError(f"한 번에 {MAX_CORPS_PER_CALL}개까지다: {len(corp_codes)}")
    payload = client.get_json(
        f"{BASE_URL}/fnlttMultiAcnt.json",
        {
            "crtfc_key": api_key,
            "corp_code": ",".join(corp_codes),
            "bsns_year": str(year),
            "reprt_code": ANNUAL_REPORT,
        },
    )
    return parse_multi_accounts_payload(payload)


def parse_multi_accounts_payload(payload: dict) -> list[dict]:
    status = payload.get("status")
    raise_for_status(status, payload.get("message"))
    if status == STATUS_NO_DATA:
        return []
    return payload["list"]
