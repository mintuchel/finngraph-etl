from __future__ import annotations

from dataclasses import replace

from pipelines.common.clients.http import HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.stocks.extractors.naver_us import fetch_isins
from pipelines.stocks.repositories.stocks import upsert_us_stocks
from pipelines.stocks.us_targets import fetch_us_stocks

logger = get_logger(__name__)


def sync_us_master() -> int:
    """새 미국 종목의 이름·티커·거래소·ISIN 을 stocks 에 넣는다. 이미 있는 종목은 이름을 그대로 두고
    거래소와 ISIN 만 최신으로 고치며, 목록에서 빠진 종목은 지우지 않는다."""
    with HttpClient() as client:
        stocks = fetch_us_stocks(client)
        isins = fetch_isins(client, [s.reuters_code for s in stocks])
    stocks = [replace(s, isin=isins.get(s.reuters_code)) for s in stocks]
    with connection() as conn:
        upsert_us_stocks(conn, stocks)
    logger.info(
        "미국 종목 마스터 동기화: %d건, ISIN %d건 (새 종목 INSERT, 기존 종목은 거래소·ISIN 갱신)",
        len(stocks),
        len(isins),
    )
    return len(stocks)
