"""종목을 청크로 나눈다. 네이버를 종목마다 치는 잡(일봉 백필·수급·상세)이 mapped task 단위로 쓴다.

수집 대상(KRX300·KOSDAQ150 편입 종목)만 고른다. 지수에서 빠진 종목은
stocks 에 남아 있어도 대상에서 빠진다.
"""

from __future__ import annotations

from pipelines.common.chunks import CHUNK_SIZE, chunked
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import UpstreamDataMissing
from pipelines.common.logging import get_logger
from pipelines.stocks.jobs.backfill_daily_candles import is_filled, today
from pipelines.stocks.repositories.stock_candles_daily import select_earliest_trade_dates
from pipelines.stocks.repositories.stocks import select_collect_target_ids
from pipelines.stocks.transformers.candles import default_start

logger = get_logger(__name__)


def ticker_chunks(size: int = CHUNK_SIZE) -> list[list[str]]:
    """대상 종목을 size개씩 나눈다. DAG가 이 결과로 청크마다 mapped task를 만든다."""
    with connection() as conn:
        targets = sorted(select_collect_target_ids(conn))
    return chunked(targets, size)


def history_ticker_chunks(
    refetch_tickers: list[str] | None = None, size: int = CHUNK_SIZE
) -> list[list[str]]:
    """일봉 백필 대상을 size개씩 나눈다.

    수집 대상 중 일봉이 2년 전까지 닿지 않는 종목만 고른다. 모두 채워져 있으면 빈 목록이고 수집
    task 는 skip 된다. 상장한 지 2년이 안 된 종목은 받을 과거가 없어도 런마다 잡힌다(종목당 호출
    한 번). refetch_tickers 를 주면 보유 일봉과 무관하게 그 종목만 나눈다.
    """
    with connection() as conn:
        targets = select_collect_target_ids(conn, refetch_tickers)
        if refetch_tickers:
            unknown = sorted(set(refetch_tickers) - targets.keys())
            if unknown:
                raise ValueError(f"stocks 에 없는 국내 종목이다: {unknown}")
            tickers = sorted(targets)
        else:
            if not targets:
                raise UpstreamDataMissing(
                    "수집 대상 종목이 없다 — stocks_kr_master_sync 를 먼저 실행"
                )
            earliest = select_earliest_trade_dates(conn, list(targets.values()))
            start = default_start(today())
            tickers = sorted(t for t, i in targets.items() if not is_filled(earliest.get(i), start))
    logger.info("일봉 백필 대상 %d (다시 받기=%s)", len(tickers), bool(refetch_tickers))
    return chunked(tickers, size)
