"""task: dedupe_articles.

검색 task 들이 넣은 후보에서 제목이 거의 같은 받아쓰기 기사를 탈락시키고, 판정·본문이 남은 기사를
청크로 나눠 돌려준다. DAG 가 청크마다 judge_articles → crawl_articles 를 만든다.

청크로 나누지 않고 한 번에 한다. 유사 제목 판정은 같은 배치의 다른 기사와 견주므로, 나눠 돌리면
청크끼리 서로를 보지 못해 같은 기사가 jev 에 여러 번 간다. LLM 도 네트워크도 쓰지 않아 다시
돌려도 비용이 없다.

돌려주는 청크는 이번 런이 넣은 기사만이 아니다. 지난 런에서 판정이나 본문 단계가 실패해 남은
기사도 든다 — 대상은 런이 아니라 행의 상태로 고른다(news_candidates).
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from pipelines.common.clients.postgres import connection
from pipelines.common.config import get_settings
from pipelines.common.logging import get_logger
from pipelines.news.repositories.news_candidates import (
    mark_deduped,
    select_titles_published_between,
    select_undeduped,
    select_unfinished_ids,
)
from pipelines.news.transformers.filters.duplicate_filter import (
    TITLE_TOKENS_KEY,
    remove_similar_titles,
)
from pipelines.news.transformers.title_tokens import title_tokens
from pipelines.news.utils.article_fields import parse_pub_date
from pipelines.stocks.matcher import get_stock_matcher

logger = get_logger(__name__)

MAX_ARTICLE_CHUNKS = 1000


def dedupe_articles(chunk_size: int | None = None) -> list[list[int]]:
    """유사 제목을 탈락시키고, 남은 일이 있는 후보의 id 를 chunk_size 개씩 나눠 돌려준다.

    chunk_size 가 None 이면 NEWS_ARTICLE_CHUNK_SIZE."""
    settings = get_settings()
    size = settings.article_chunk_size if chunk_size is None else chunk_size
    if size < 1:
        raise ValueError(f"청크 크기는 1 이상이어야 한다: {size}")

    with connection() as conn:
        fresh = select_undeduped(conn)
        stored_titles = _stored_titles_near(conn, fresh, settings.title_duplicate_days)

    _attach_title_tokens(fresh)
    kept, similar = remove_similar_titles(
        fresh, stored_titles, settings.title_duplicate_min, settings.title_duplicate_days
    )

    with connection() as conn:
        mark_deduped(
            conn,
            {item["_candidate_id"]: item[TITLE_TOKENS_KEY] for item in kept},
            {
                entry["removed_item"]["_candidate_id"]: entry["removed_item"][TITLE_TOKENS_KEY]
                for entry in similar
            },
        )
        unfinished = select_unfinished_ids(conn)

    chunks = [unfinished[i : i + size] for i in range(0, len(unfinished), size)]
    logger.info(
        "[dedupe_articles] 새 후보 %d → 유사 제목 제거 %d (저장분 %d / 배치 %d),"
        " 남은 일이 있는 후보 %d건(지난 런 이월 %d) → 청크 %d개",
        len(fresh),
        len(kept),
        sum("matched_item" not in entry for entry in similar),
        sum("matched_item" in entry for entry in similar),
        len(unfinished),
        len(unfinished) - len(kept),
        len(chunks),
    )
    if len(chunks) > MAX_ARTICLE_CHUNKS:
        logger.warning(
            "[dedupe_articles] 청크가 %d개라 앞의 %d개만 돌린다 — 나머지 %d건은 다음 런이"
            " 이어받는다",
            len(chunks),
            MAX_ARTICLE_CHUNKS,
            sum(len(chunk) for chunk in chunks[MAX_ARTICLE_CHUNKS:]),
        )
        chunks = chunks[:MAX_ARTICLE_CHUNKS]
    return chunks


def _stored_titles_near(
    conn: Any, items: list[dict[str, Any]], window_days: int
) -> list[tuple[str, datetime, list[str]]]:
    """items 의 발행 시각에서 window_days 일 안쪽에 발행된 비교 대상의 (제목, 발행 시각, 토큰)."""
    if not items:
        return []
    published = [parse_pub_date(item["pubDate"]) for item in items]
    window = timedelta(days=window_days)
    return select_titles_published_between(conn, min(published) - window, max(published) + window)


def _attach_title_tokens(items: list[dict[str, Any]]) -> None:
    """기사마다 제목 토큰(`_title_tokens`)을 붙인다. 기사가 없으면 사전과 Kiwi 를 읽지 않는다."""
    if not items:
        return
    stock_matcher = get_stock_matcher()
    for item in items:
        item[TITLE_TOKENS_KEY] = title_tokens(item.get("title", ""), stock_matcher)
