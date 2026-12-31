from __future__ import annotations

from pipelines.common.clients.http import Blocked, HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.companies.repositories.companies import upsert_us_companies
from pipelines.companies.transformers.us import to_us_company
from pipelines.stocks.extractors.naver_us import fetch_overview
from pipelines.stocks.repositories.stocks import select_us_stock_ids
from pipelines.stocks.us_targets import fetch_us_stocks

logger = get_logger(__name__)

PROGRESS_EVERY = 50


def collect_us_profiles() -> int:
    """stocks 의 미국 종목마다 회사(이름·소개·이미지)를 네이버 해외주식 overview 로 companies 에
    upsert 한다 (stocks_us_master_sync 가 먼저 돈다).

    reutersCode 는 목록 API 를 다시 받아 얻는다. 회사를 하나씩 받아 받는 즉시 커밋한다.
    차단이든 다른 예외든 중간에 멈춰도 그 전 회사들은 이미 커밋돼 있다.
    """
    with connection() as conn:
        stock_ids = select_us_stock_ids(conn)
    loaded, failed = 0, 0
    with HttpClient() as client:
        stocks = fetch_us_stocks(client)
        targets = [s for s in stocks if (s.exchange, s.ticker) in stock_ids]
        logger.info(
            "미국 회사 수집 시작: 대상 %d (stocks 에 없는 종목 %d)",
            len(targets),
            len(stocks) - len(targets),
        )
        for i, stock in enumerate(targets, 1):
            try:
                overview = fetch_overview(client, stock.reuters_code)
                company = to_us_company(overview, stock.exchange, stock.ticker)
            except (Blocked, NonRetryableError):
                raise
            except Exception as exc:
                failed += 1
                logger.warning("미국 회사 수집 실패 %s: %r", stock.reuters_code, exc)
                continue
            with connection() as conn:
                upsert_us_companies(conn, [company])
            loaded += 1
            if i % PROGRESS_EVERY == 0 or i == len(targets):
                logger.info("진행 %d/%d: 적재 %d, 실패 %d", i, len(targets), loaded, failed)

    logger.info("미국 회사: 대상 %d, 적재 %d, 실패 %d", len(targets), loaded, failed)
    check_failure_rate(failed, len(targets))
    return loaded
