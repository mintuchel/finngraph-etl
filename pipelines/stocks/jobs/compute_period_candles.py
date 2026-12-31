from __future__ import annotations

from collections.abc import Sequence
from datetime import date, timedelta

import psycopg

from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.stocks.models import DOMESTIC_EXCHANGES
from pipelines.stocks.repositories.stock_candles_period import (
    compute_period_candles as compute_period_candles_in_db,
)
from pipelines.stocks.repositories.stock_candles_period import (
    select_latest_base_dates,
    select_stocks_behind_daily,
)
from pipelines.stocks.repositories.stocks import select_stock_ids_by_exchange
from pipelines.stocks.transformers.candles import (
    PERIODS,
    default_start,
    floor_period_start,
    latest_period_start,
)

logger = get_logger(__name__)

OVERLAP = timedelta(days=7)


def incremental_start(exchanges: Sequence[str] = DOMESTIC_EXCHANGES) -> date | None:
    """정시 DAG 의 시작일 — 그 시장의 기간봉 테이블의 최신 base_date 의 OVERLAP 앞.

    기간봉이 비어 있으면 None 이다. 그대로 compute_period_candles(start=None) 에 넘기면
    기본값(2년 전)부터 계산한다.
    """
    with connection() as conn:
        latest = latest_period_start(select_latest_base_dates(conn, exchanges))
    return latest - OVERLAP if latest else None


def _compute(conn: psycopg.Connection, start: date, stock_ids: list[int]) -> None:
    for period in PERIODS:
        since = floor_period_start(start, period)
        compute_period_candles_in_db(conn, period, since, stock_ids)
        logger.info("기간봉 %s 계산: since=%s", period, since)


def compute_period_candles(
    start: date | None = None, exchanges: Sequence[str] = DOMESTIC_EXCHANGES
) -> None:
    """그 시장 전 종목의 주봉·월봉을 start(기본 2년 전)가 속한 주·월부터 일봉으로 다시 계산한다."""
    with connection() as conn:
        stock_ids = select_stock_ids_by_exchange(conn, exchanges)
        _compute(conn, start or default_start(date.today()), stock_ids)


def backfill_period_candles(
    refetch_tickers: list[str] | None = None, exchanges: Sequence[str] = DOMESTIC_EXCHANGES
) -> int:
    """백필용. 그 시장에서 기간봉이 일봉의 시작까지 닿지 않는 종목만 계산하고 종목 수를 돌려준다.

    refetch_tickers 를 주면 그 종목의 최근 2년을 다시 계산한다. 일봉을 덮어쓴 것이라 날짜만 봐서는
    기간봉이 뒤처진 것을 알 수 없다.
    """
    with connection() as conn:
        if refetch_tickers:
            stock_ids = select_stock_ids_by_exchange(conn, exchanges, refetch_tickers)
            start = default_start(date.today())
        else:
            behind = select_stocks_behind_daily(conn, exchanges)
            stock_ids = list(behind)
            start = min(behind.values(), default=None)
        if stock_ids:
            _compute(conn, start, stock_ids)
    logger.info("기간봉 백필: %d종목", len(stock_ids))
    return len(stock_ids)
