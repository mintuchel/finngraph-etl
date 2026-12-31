from __future__ import annotations

from pipelines.common.clients.http import Blocked, HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.companies.extractors.stockplus import fetch_statements
from pipelines.companies.repositories.companies import select_company_targets
from pipelines.companies.repositories.company_fundamentals import upsert_income_statements
from pipelines.companies.transformers.stockplus import (
    count_separate_basis,
    parse_income_statements,
)

logger = get_logger(__name__)

PROGRESS_EVERY = 10


def backfill_income_statements(tickers: list[str] | None = None, start_year: int = 2015) -> int:
    """stockplus 연간 손익(컨센서스 포함)을 회사마다 받아 받는 즉시 커밋한다.

    DAG는 company_ticker_chunks로 나눈 청크마다 mapped task로 이 함수를 부른다. 차단이든
    다른 예외든 중간에 멈춰도 그 전 회사들은 이미 커밋돼 있다.
    """
    with connection() as conn:
        targets = select_company_targets(conn, tickers)
    logger.info(
        "손익 수집 시작: 대상 %d, %d년부터",
        len(targets),
        start_year,
    )

    loaded, consensus, separate_basis, failed, empty = 0, 0, 0, 0, 0
    with HttpClient() as client:
        for i, target in enumerate(targets, 1):
            try:
                payload = fetch_statements(client, target.ticker)
                parsed = parse_income_statements(payload, target.company_id, start_year)
                separate = count_separate_basis(payload, start_year)
            except (Blocked, NonRetryableError):
                raise
            except Exception as exc:
                failed += 1
                logger.warning("손익 수집 실패 %s: %r", target.ticker, exc)
                continue
            if parsed:
                with connection() as conn:
                    upsert_income_statements(conn, parsed)
                loaded += len(parsed)
                consensus += sum(r.is_consensus for r in parsed)
                separate_basis += separate
            else:
                empty += 1
                logger.info("손익 없음 %s (company_id=%d)", target.ticker, target.company_id)
            if i % PROGRESS_EVERY == 0 or i == len(targets):
                logger.info(
                    "진행 %d/%d: 행 %d(컨센서스 %d), 손익 없음 %d, 실패 %d",
                    i,
                    len(targets),
                    loaded,
                    consensus,
                    empty,
                    failed,
                )

    logger.info(
        "손익: 회사 %d, 행 %d(컨센서스 %d), 손익 없음 %d, 실패 %d, 별도 기준 %d",
        len(targets),
        loaded,
        consensus,
        empty,
        failed,
        separate_basis,
    )
    check_failure_rate(failed, len(targets))
    return loaded
