"""task: select_backfill_tickers — 과거 리서치를 받을 종목을 골라 청크로 나눈다.

평소에는 수집 대상(KRX300·KOSDAQ150) 중 리서치가 한 건도 없는 종목만 고른다. 새로 편입된 종목이
여기에 걸린다. 증권사 리서치가 아예 없는 종목은 런마다 다시 잡히지만 종목당 목록 호출 한 번이다.
all_tickers 면 수집 대상 전부다 — 이미 있는 리서치는 backfill_reports 가 건너뛴다.
"""

from __future__ import annotations

from pipelines.common.chunks import CHUNK_SIZE, chunked
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import UpstreamDataMissing
from pipelines.common.logging import get_logger
from pipelines.researches.repositories.researches import select_stock_ids_with_reports
from pipelines.stocks.repositories.stocks import select_collect_target_ids

logger = get_logger(__name__)


def select_backfill_tickers(all_tickers: bool = False, size: int = CHUNK_SIZE) -> list[list[str]]:
    with connection() as conn:
        targets = select_collect_target_ids(conn)
        if not targets:
            raise UpstreamDataMissing("수집 대상 종목이 없다 — stocks_kr_master_sync 를 먼저 실행")
        filled = set() if all_tickers else select_stock_ids_with_reports(conn)
    tickers = sorted(ticker for ticker, stock_id in targets.items() if stock_id not in filled)
    logger.info("리서치 백필 대상 %d/%d (전체=%s)", len(tickers), len(targets), all_tickers)
    return chunked(tickers, size)
