from __future__ import annotations

from collections.abc import Sequence

from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.stocks.models import DOMESTIC_EXCHANGES
from pipelines.stocks.repositories.stocks import update_period_change_rates

logger = get_logger(__name__)


def compute_returns(
    tickers: list[str] | None = None, exchanges: Sequence[str] = DOMESTIC_EXCHANGES
) -> int:
    """그 시장 종목의 기간 등락률(1주·1달·3달) 스냅샷을 최신 일봉 기준으로 갱신한다."""
    with connection() as conn:
        changed = update_period_change_rates(conn, tickers, exchanges)
    logger.info("기간 등락률 갱신: %d종목 변경", changed)
    return changed
