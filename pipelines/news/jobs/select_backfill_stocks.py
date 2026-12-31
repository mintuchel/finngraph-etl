"""task: select_backfill_stocks.

KRX100 종목 전부를 청크로 나눈다. 다시 트리거하면 전 종목을 다시 검색하고,
이미 장부에 있는 기사는 search_articles 가 걸러 낸다.
"""

from __future__ import annotations

from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.news.jobs.stock_chunks import chunk_stock_ids
from pipelines.stocks.repositories.stocks import select_krx100_stock_ids

logger = get_logger(__name__)


def select_backfill_stocks(chunk_size: int | None = None) -> list[list[int]]:
    """chunk_size 가 None 이면 NEWS_COLLECT_CHUNK_SIZE."""
    with connection() as conn:
        stock_ids = select_krx100_stock_ids(conn)
    chunks = chunk_stock_ids(stock_ids, chunk_size)
    logger.info("[select_backfill_stocks] 종목 %d개, 청크 %d개", len(stock_ids), len(chunks))
    return chunks
