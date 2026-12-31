from __future__ import annotations

from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.companies.repositories.companies import select_company_targets
from pipelines.companies.repositories.company_fundamentals import (
    compute_debt_ratios as compute_debt_ratios_in_db,
)

logger = get_logger(__name__)


def compute_debt_ratios(tickers: list[str] | None = None) -> None:
    with connection() as conn:
        company_ids = (
            [t.company_id for t in select_company_targets(conn, tickers)] if tickers else None
        )
        compute_debt_ratios_in_db(conn, company_ids)
    label = "전체" if company_ids is None else f"{len(company_ids)}개 회사"
    logger.info("부채비율 계산 완료: %s", label)
