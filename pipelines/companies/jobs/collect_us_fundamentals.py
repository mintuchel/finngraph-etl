from __future__ import annotations

from pipelines.common.clients.http import Blocked
from pipelines.common.clients.postgres import connection
from pipelines.common.clients.yahoo import KrwRates
from pipelines.common.failures import (
    NonRetryableError,
    UpstreamDataMissing,
    check_failure_rate,
)
from pipelines.common.logging import get_logger
from pipelines.companies.extractors.yahoo import fetch_financials
from pipelines.companies.repositories.companies import select_us_company_ids
from pipelines.companies.repositories.company_fundamentals import (
    upsert_balance_sheets,
    upsert_income_statements,
)
from pipelines.companies.transformers.yahoo import (
    to_balance_sheets,
    to_consensus,
    to_income_statements,
)

logger = get_logger(__name__)

PROGRESS_EVERY = 50


def collect_us_fundamentals() -> int:
    """미국 회사의 연간 실적·재무상태와 매출 추정치를 야후에서 받아 원화로 넣는다.
    회사마다 받는 즉시 커밋한다."""
    with connection() as conn:
        company_ids = select_us_company_ids(conn)
    if not company_ids:
        raise UpstreamDataMissing("미국 회사가 없다 — companies_us_master_sync 를 먼저 실행")

    rates = KrwRates()
    loaded, failed, empty = 0, 0, 0
    for i, (ticker, company_id) in enumerate(company_ids.items(), 1):
        try:
            financials = fetch_financials(ticker)
            rate = rates.get(financials.currency)
            income = to_income_statements(financials.income, company_id, rate)
            consensus = to_consensus(
                financials.revenue_estimate, financials.income, company_id, rate
            )
            sheets = to_balance_sheets(financials.balance, ticker, rate)
        except (Blocked, NonRetryableError):
            raise
        except Exception as exc:
            failed += 1
            logger.warning("미국 재무 수집 실패 %s: %r", ticker, exc)
            continue
        if income or sheets:
            with connection() as conn:
                upsert_income_statements(conn, income + consensus)
                upsert_balance_sheets(conn, company_ids, sheets)
            loaded += len(income) + len(consensus)
        else:
            empty += 1
            logger.info("미국 재무 없음 %s", ticker)
        if i % PROGRESS_EVERY == 0 or i == len(company_ids):
            logger.info("진행 %d/%d: 행 %d, 실패 %d", i, len(company_ids), loaded, failed)

    logger.info(
        "미국 재무: 회사 %d, 행 %d, 없음 %d, 실패 %d", len(company_ids), loaded, empty, failed
    )
    check_failure_rate(failed, len(company_ids))
    return loaded
