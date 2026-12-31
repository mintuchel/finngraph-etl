from __future__ import annotations

from pipelines.common.clients.http import Blocked, HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.stocks.extractors.naver import fetch_detail
from pipelines.stocks.repositories.stocks import select_stock_ids, update_indicators
from pipelines.stocks.transformers.indicators import to_indicators

logger = get_logger(__name__)

PROGRESS_EVERY = 10


def collect_indicators(tickers: list[str] | None = None) -> int:
    """네이버 종목 상세로 폴링 시세에 없는 투자지표(PER·EPS·PBR·BPS·ROE·52주·배당·상장주식수)만
    stocks 에 쓴다. 일봉·등락률·시총은 stocks_kr_quotes_collect 가 폴링 시세로 쓰므로
    덮어쓰지 않는다.

    DAG는 ticker_chunks로 나눈 청크마다 mapped task로 이 함수를 부른다.
    종목을 하나씩 받아 받는 즉시 커밋한다. 차단이든 다른 예외든 중간에 멈춰도 그 전 종목들은
    이미 커밋돼 있다.
    """
    with connection() as conn:
        stock_ids = select_stock_ids(conn, tickers)
    logger.info("투자지표 수집 시작: 대상 %d", len(stock_ids))

    loaded, failed = 0, 0
    with HttpClient() as client:
        for i, ticker in enumerate(sorted(stock_ids), 1):
            try:
                indicators = to_indicators(fetch_detail(client, ticker), ticker)
            except (Blocked, NonRetryableError):
                raise
            except Exception as exc:
                failed += 1
                logger.warning("투자지표 수집 실패 %s: %r", ticker, exc)
                continue
            with connection() as conn:
                update_indicators(conn, stock_ids, [indicators])
            loaded += 1
            if i % PROGRESS_EVERY == 0 or i == len(stock_ids):
                logger.info("진행 %d/%d: 지표 %d, 실패 %d", i, len(stock_ids), loaded, failed)

    logger.info("투자지표: 종목 %d, 지표 %d, 실패 %d", len(stock_ids), loaded, failed)
    check_failure_rate(failed, len(stock_ids))
    return loaded
