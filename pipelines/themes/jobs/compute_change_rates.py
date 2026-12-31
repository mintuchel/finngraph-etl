from __future__ import annotations

from datetime import date

from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.stocks.repositories.stock_candles_daily import select_first_trade_date
from pipelines.themes.repositories import theme_candles_daily, theme_candles_period
from pipelines.themes.transformers.candles import resolve_start

logger = get_logger(__name__)


def compute_change_rates(start: date | None = None, theme_ids: list[int] | None = None) -> int:
    """start 이후 테마 일봉과, start가 속한 주·월부터의 주·월봉 등락률(직전 봉 종가 대비 %)을
    다시 계산한다. 일봉·기간봉 계산 뒤에 같은 구간으로 부른다. 값이 바뀐 행 수를 돌려준다."""
    with connection() as conn:
        start = resolve_start(start, select_first_trade_date(conn))
        targets = theme_ids or None
        changed = theme_candles_daily.refresh_change_rates(conn, start, targets)
        changed += theme_candles_period.refresh_change_rates(conn, start, targets)
    logger.info("테마 봉 등락률 계산: %d행 변경 (기준 %s)", changed, start)
    return changed
