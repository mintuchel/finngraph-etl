"""task: select_stocks — 정시 수집 대상 종목.

stocks 의 전 종목(국내·미국)을 NEWS_COLLECT_CHUNK_SIZE 개씩 청크로 나눠 돌려준다 — DAG 가 청크마다
search_articles 를 만든다.
"""

from __future__ import annotations

from pipelines.common.clients.postgres import connection
from pipelines.common.failures import UpstreamDataMissing
from pipelines.common.logging import get_logger
from pipelines.news.jobs.stock_chunks import chunk_stock_ids
from pipelines.stocks.repositories.stocks import select_all_stock_ids

logger = get_logger(__name__)


def select_stocks(chunk_size: int | None = None) -> list[list[int]]:
    """chunk_size 가 None 이면 NEWS_COLLECT_CHUNK_SIZE."""
    with connection() as conn:
        stock_ids = sorted(select_all_stock_ids(conn).values())
    if not stock_ids:
        raise UpstreamDataMissing("stocks 가 비어 있다 — stocks_kr_master_sync 를 먼저 실행")
    chunks = chunk_stock_ids(stock_ids, chunk_size)
    logger.info("[select_stocks] 종목 %d개, 청크 %d개", len(stock_ids), len(chunks))
    return chunks
