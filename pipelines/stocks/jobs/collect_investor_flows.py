from __future__ import annotations

from datetime import date

from pipelines.common.clients.http import Blocked, HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.stocks.extractors.naver import TREND_BACKFILL_DAYS, fetch_trend
from pipelines.stocks.models import InvestorFlow
from pipelines.stocks.repositories.stock_investor_flows import (
    select_latest_flow_dates,
    upsert_investor_flows,
)
from pipelines.stocks.repositories.stocks import select_stock_ids
from pipelines.stocks.transformers.flows import parse_trend

logger = get_logger(__name__)

PROGRESS_EVERY = 10
INCREMENTAL_MIN_DAYS = 10


def today() -> date:
    return date.today()


def incremental_days(latest: date | None, today: date) -> int:
    """증분 모드에서 종목 하나에 요청할 거래일 수.

    API 가 날짜 구간이 아니라 "최신부터 N거래일" 만 준다. 최신 수급 일자부터 오늘까지의 달력 일수를
    쓴다 — 거래일 수보다 항상 크거나 같아 모자라지 않는다. 최소 INCREMENTAL_MIN_DAYS, 최대
    TREND_BACKFILL_DAYS. 수급이 없는 종목(새로 편입된 종목)은 최대값이다.
    """
    if latest is None:
        return TREND_BACKFILL_DAYS
    return min(max((today - latest).days, INCREMENTAL_MIN_DAYS), TREND_BACKFILL_DAYS)


def collect_investor_flows(
    tickers: list[str] | None = None,
    days: int | None = None,
    incremental: bool = False,
) -> int:
    """최신 거래일부터 거꾸로 days개. 기본값은 300개(200+100 두 페이지).

    incremental=True(정시 DAG)면 days 대신 종목마다 incremental_days 를 쓴다 — 종목별 최신 수급
    일자부터 오늘까지. 둘을 함께 줄 수는 없다.

    날짜 범위가 아니라 거래일 개수로 받는다. 네이버 investor-trend API가 최신부터 페이지로만 준다.
    DAG는 ticker_chunks로 나눈 청크마다 mapped task로 이 함수를 부른다.
    종목을 하나씩 받아 받는 즉시 그 종목 수급을 커밋한다. 차단(Blocked)이든 다른 예외든
    중간에 멈춰도 그 전 종목들은 이미 커밋돼 있다.
    """
    if incremental and days is not None:
        raise ValueError("incremental 과 days 는 함께 줄 수 없다")
    days = TREND_BACKFILL_DAYS if days is None else days
    with connection() as conn:
        stock_ids = select_stock_ids(conn, tickers)
        latest = select_latest_flow_dates(conn, list(stock_ids.values())) if incremental else {}
    run_date = today()

    def days_for(ticker: str) -> int:
        if not incremental:
            return days
        return incremental_days(latest.get(stock_ids[ticker]), run_date)

    logger.info(
        "수급 수집 시작: 대상 %d, 거래일 %s",
        len(stock_ids),
        "종목별(증분)" if incremental else f"{days}개",
    )

    loaded, failed, empty = 0, 0, 0
    with HttpClient() as client:
        for i, ticker in enumerate(sorted(stock_ids), 1):
            try:
                rows: list[InvestorFlow] = parse_trend(
                    fetch_trend(client, ticker, days_for(ticker)), ticker
                )
            except (Blocked, NonRetryableError):
                raise
            except Exception as exc:
                failed += 1
                logger.warning("수급 수집 실패 %s: %r", ticker, exc)
                continue
            if rows:
                with connection() as conn:
                    upsert_investor_flows(conn, stock_ids, rows)
                loaded += len(rows)
            else:
                empty += 1
                logger.info("수급 없음 %s", ticker)
            if i % PROGRESS_EVERY == 0 or i == len(stock_ids):
                logger.info(
                    "진행 %d/%d: 행 %d, 수급 없음 %d, 실패 %d",
                    i,
                    len(stock_ids),
                    loaded,
                    empty,
                    failed,
                )

    logger.info(
        "수급: 종목 %d, 행 %d, 수급 없음 %d, 실패 %d",
        len(stock_ids),
        loaded,
        empty,
        failed,
    )
    check_failure_rate(failed, len(stock_ids))
    return loaded
