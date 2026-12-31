from __future__ import annotations

from datetime import date

from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.stocks.repositories.stock_candles_daily import select_first_trade_date
from pipelines.stocks.transformers.candles import floor_period_start
from pipelines.themes.repositories.theme_candles_period import (
    compute_period_candles as compute_period_candles_in_db,
)
from pipelines.themes.transformers.candles import resolve_start

logger = get_logger(__name__)


def compute_period_candles(start: date | None = None, theme_ids: list[int] | None = None) -> None:
    """테마 일봉으로 주봉·월봉을 다시 계산한다. start가 속한 주·월부터 끝까지 전부 다시 집계한다.

    end는 받지 않는다 — 체인 지수라 중간 구간만 고치면 뒤와 이어지지 않는다.
    """
    with connection() as conn:
        start = resolve_start(start, select_first_trade_date(conn))
        for period in ("W", "M"):
            since = floor_period_start(start, period)
            compute_period_candles_in_db(conn, period, since, theme_ids or None)
            logger.info("테마 기간봉 %s 계산: since=%s", period, since)
