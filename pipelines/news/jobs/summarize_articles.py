"""task: summarize_articles — 승격된 클러스터의 대표 기사를 요약해 summary 에 쓴다.
summary 는 jsonb 한 컬럼(문단 + 포인트)이다. 요약(LLM 호출)에 실패한 기사는 NULL 로 남는다. 나온
요약을 한 트랜잭션으로 모두 저장한 뒤 실패율이 10% 를 넘으면 task 를 실패시킨다 — retry 는
summary 가 없는 기사만 읽으므로 실패분만 다시 요약한다. 그 뒤에도 남은 기사는 다음 런이 다시
본다."""

from __future__ import annotations

from pipelines.common.clients.postgres import connection
from pipelines.common.config import get_settings
from pipelines.common.failures import check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.news.repositories.news import select_unsummarized, update_summary
from pipelines.news.transformers.summarizer import summarize_news_items

logger = get_logger(__name__)


def summarize_articles() -> dict[str, int]:
    settings = get_settings()
    with connection() as conn:
        items = select_unsummarized(conn, settings.cluster_promote_size)
    rows = summarize_news_items(items, max_concurrency=settings.llm_max_concurrency)
    saved = 0
    with connection() as conn:
        for news_id, summary, points in rows:
            update_summary(conn, news_id, summary, points)
            saved += 1
    logger.info("[summarize_articles] 미요약 %d → 요약 %d / 저장 %d", len(items), len(rows), saved)
    check_failure_rate(len(items) - len(rows), len(items))
    return {"fetched": len(items), "summarized": len(rows), "saved": saved}
