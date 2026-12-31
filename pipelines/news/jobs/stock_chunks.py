"""종목 id 를 검색 청크로 나눈다.

select_stocks(정시)·select_backfill_stocks(백필)가 검색 대상을 이걸로 나누고, DAG 가 청크마다
search_articles 를 만든다. 청크 하나 = NEWS_COLLECT_CHUNK_SIZE 종목 × 키워드 수 × 최대 페이지.
검색 task 는 종목마다 후보를 커밋하고, 실패하면 그 task 만 다시 돈다. 판정·본문 단계의
기사 청크는 dedupe_articles 가 따로 나눈다(NEWS_ARTICLE_CHUNK_SIZE).
"""

from __future__ import annotations

from pipelines.common.config import get_settings


def chunk_stock_ids(stock_ids: list[int], size: int | None = None) -> list[list[int]]:
    """stock_ids 를 size 개씩 나눈다. size 가 None 이면 NEWS_COLLECT_CHUNK_SIZE."""
    size = get_settings().collect_chunk_size if size is None else size
    if size < 1:
        raise ValueError(f"청크 크기는 1 이상이어야 한다: {size}")
    return [stock_ids[i : i + size] for i in range(0, len(stock_ids), size)]
