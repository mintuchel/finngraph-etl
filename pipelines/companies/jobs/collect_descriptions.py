from __future__ import annotations

from pipelines.common.clients.http import Blocked, HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.companies.repositories.companies import select_company_targets, update_descriptions
from pipelines.companies.transformers.profiles import to_description
from pipelines.stocks.extractors.naver import fetch_detail

logger = get_logger(__name__)

PROGRESS_EVERY = 100


def collect_descriptions(tickers: list[str] | None = None) -> int:
    """회사를 하나씩 받아 받는 즉시 그 회사 설명을 커밋한다. 차단이든 다른 예외든 중간에
    멈춰도 그 전 회사들은 이미 커밋돼 있다."""
    with connection() as conn:
        targets = select_company_targets(conn, tickers)
    logger.info("회사 설명 수집 시작: 대상 %d", len(targets))

    loaded, failed, empty = 0, 0, 0
    with HttpClient() as client:
        for i, target in enumerate(targets, 1):
            try:
                description = to_description(fetch_detail(client, target.ticker))
            except (Blocked, NonRetryableError):
                raise
            except Exception as exc:
                failed += 1
                logger.warning("설명 수집 실패 %s: %r", target.ticker, exc)
                continue
            if description:
                with connection() as conn:
                    update_descriptions(conn, [(target.company_id, description)])
                loaded += 1
            else:
                empty += 1
                logger.info("설명 없음 %s (company_id=%d)", target.ticker, target.company_id)
            if i % PROGRESS_EVERY == 0 or i == len(targets):
                logger.info(
                    "진행 %d/%d: 적재 %d, 설명 없음 %d, 실패 %d",
                    i,
                    len(targets),
                    loaded,
                    empty,
                    failed,
                )

    logger.info(
        "회사 설명: 대상 %d, 적재 %d, 설명 없음 %d, 실패 %d",
        len(targets),
        loaded,
        empty,
        failed,
    )
    check_failure_rate(failed, len(targets))
    return loaded
