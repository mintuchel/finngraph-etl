from __future__ import annotations

from datetime import date

from pipelines.common.clients.http import Blocked, HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.config import get_settings
from pipelines.common.failures import ConfigError, NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.companies.extractors.dart import (
    MAX_CORPS_PER_CALL,
    DartUnavailable,
    fetch_multi_accounts,
)
from pipelines.companies.repositories.companies import select_company_targets
from pipelines.companies.repositories.company_fundamentals import upsert_balance_sheets
from pipelines.companies.transformers.dart import parse_balance_sheets

logger = get_logger(__name__)

PROGRESS_EVERY = 10


def backfill_balance_sheets(tickers: list[str] | None = None, start_year: int = 2015) -> int:
    """사업보고서 기준 연간 재무상태. 올해 사업보고서는 아직 없으므로 작년까지 조회한다.

    DAG는 company_ticker_chunks로 나눈 청크(50회사)마다 mapped task로 이 함수를 부른다.
    청크는 DART 다중회사 한도(100) 안이라 연도마다 호출 한 번이고, 호출마다 받는 즉시 커밋한다.
    차단이든 다른 예외든 중간에 멈춰도 그 전 호출분은 이미 커밋돼 있다.
    """
    api_key = get_settings().dart_api_key
    if not api_key:
        raise ConfigError("DART_API_KEY가 비어 있다")

    with connection() as conn:
        targets = select_company_targets(conn, tickers)
    corp_to_company = {t.corp_code: t.company_id for t in targets}

    corp_codes = sorted(corp_to_company)
    end_year = date.today().year - 1
    requests = [
        (year, corp_codes[i : i + MAX_CORPS_PER_CALL])
        for year in range(start_year, end_year + 1)
        for i in range(0, len(corp_codes), MAX_CORPS_PER_CALL)
    ]
    logger.info(
        "재무상태 수집 시작: 회사 %d, %d~%d년, DART 호출 %d건",
        len(targets),
        start_year,
        end_year,
        len(requests),
    )

    loaded, failed, empty = 0, 0, 0
    with HttpClient() as client:
        for i, (year, chunk) in enumerate(requests, 1):
            try:
                rows = fetch_multi_accounts(client, api_key, chunk, year)
                parsed = parse_balance_sheets(rows, year)
            except (Blocked, NonRetryableError, DartUnavailable):
                raise
            except Exception as exc:
                failed += 1
                logger.warning(
                    "재무상태 조회 실패 year=%s, 회사 %d개(%s~%s): %r",
                    year,
                    len(chunk),
                    chunk[0],
                    chunk[-1],
                    exc,
                )
                continue
            if parsed:
                with connection() as conn:
                    upsert_balance_sheets(conn, corp_to_company, parsed)
                loaded += len(parsed)
            else:
                empty += 1
                logger.info(
                    "재무상태 없음 year=%s, 회사 %d개(%s~%s)", year, len(chunk), chunk[0], chunk[-1]
                )
            if i % PROGRESS_EVERY == 0 or i == len(requests):
                logger.info(
                    "진행 %d/%d: 행 %d, 응답 없음 %d, 실패 %d",
                    i,
                    len(requests),
                    loaded,
                    empty,
                    failed,
                )

    logger.info(
        "재무상태: 호출 %d, 행 %d, 응답 없음 %d, 실패 %d",
        len(requests),
        loaded,
        empty,
        failed,
    )
    check_failure_rate(failed, len(requests))
    return loaded
