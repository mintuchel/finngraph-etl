from __future__ import annotations

from pipelines.common.clients.http import HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.stocks.extractors.kis_master import MASTER_URLS, fetch_master
from pipelines.stocks.models import MasterStock
from pipelines.stocks.repositories.stocks import update_existing_stocks, upsert_stocks
from pipelines.stocks.transformers.blocked import drop_blocked, load_blocked_tickers
from pipelines.stocks.transformers.kis_master import ensure_master_size, parse_master

logger = get_logger(__name__)


def _fetch() -> list[MasterStock]:
    stocks: list[MasterStock] = []
    with HttpClient() as client:
        for exchange in MASTER_URLS:
            stocks.extend(parse_master(fetch_master(client, exchange), exchange))
    return stocks


def sync_master() -> int:
    """KIS 마스터의 KOSPI·KOSDAQ 보통주 중 수집 대상(KRX300·KOSDAQ150)만 stocks에 upsert한다.

    대상이 아닌 보통주는 새로 넣지 않는다. 다만 예전에 들어온 행(지수에서 빠진 종목 등)은
    지우지 않고 시장·편입 플래그만 최신으로 고친다. 상장폐지 행도 지우지 않는다.
    이미 있는 행의 이름은 덮어쓰지 않는다.

    data/blocked_tickers.csv 의 종목은 넣지도 고치지도 않는다 (이미 있는 행은 그대로 둔다).
    """
    stocks = _fetch()
    ensure_master_size(stocks)
    allowed = drop_blocked(stocks, load_blocked_tickers())
    blocked_count = len(stocks) - len(allowed)
    stocks = allowed
    targets = [s for s in stocks if s.is_collect_target]
    others = [s for s in stocks if not s.is_collect_target]

    with connection() as conn:
        upsert_stocks(conn, targets)
        update_existing_stocks(conn, others)

    logger.info(
        "종목 마스터 동기화: 보통주 %d건 중 수집 대상(KRX300·KOSDAQ150) %d건 upsert, "
        "나머지는 기존 행만 갱신 (금지 종목 %d건 제외)",
        len(stocks),
        len(targets),
        blocked_count,
    )
    return len(targets)
