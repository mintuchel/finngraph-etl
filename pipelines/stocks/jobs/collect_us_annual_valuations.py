from __future__ import annotations

from pipelines.common.clients.http import Blocked, HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.stocks.extractors.naver_us import fetch_annual_ratios
from pipelines.stocks.repositories.stock_valuations import upsert_valuations
from pipelines.stocks.repositories.stocks import select_us_stock_ids
from pipelines.stocks.transformers.us_valuations import to_us_valuations
from pipelines.stocks.us_targets import fetch_us_stocks

logger = get_logger(__name__)


def collect_us_annual_valuations() -> int:
    """미국 종목의 연도별 PER·PBR·EPS·BPS·DPS·배당성향을 네이버에서 받아 종목마다 커밋한다."""
    with connection() as conn:
        stock_ids = {ticker: i for (_, ticker), i in select_us_stock_ids(conn).items()}
    loaded, failed, empty = 0, 0, 0
    with HttpClient() as client:
        targets = [s for s in fetch_us_stocks(client) if s.ticker in stock_ids]
        for stock in targets:
            try:
                valuations = to_us_valuations(
                    fetch_annual_ratios(client, stock.reuters_code), stock.ticker
                )
            except (Blocked, NonRetryableError):
                raise
            except Exception as exc:
                failed += 1
                logger.warning("미국 연도별 투자지표 실패 %s: %r", stock.reuters_code, exc)
                continue
            if not valuations:
                empty += 1
                logger.info("미국 연도별 투자지표 없음 %s", stock.reuters_code)
                continue
            with connection() as conn:
                upsert_valuations(conn, stock_ids, valuations)
            loaded += len(valuations)

    logger.info(
        "미국 연도별 투자지표: 종목 %d, 행 %d, 없음 %d, 실패 %d",
        len(targets),
        loaded,
        empty,
        failed,
    )
    check_failure_rate(failed, len(targets))
    return loaded
