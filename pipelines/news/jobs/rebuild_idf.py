"""task: rebuild_idf.

클러스터 판정용 IDF 사전(news_cluster_idf_terms·news_cluster_idf_meta)을 최근 NEWS_CLUSTER_IDF_DAYS
일의 벡터화된 뉴스 전체로 다시 집계해 통째로 교체한다. 한 트랜잭션이라 실패하면 이전 표가 남는다.
news_articles_cluster 가 벡터화 뒤·판정 앞에 매 런 돌리므로 이번 런의 새 기사까지 표에 들어간다.
판정은 이 표를 시작 때 읽어 끝까지 고정한다. 재구축이 실패하면 이전 표로 판정한다.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from pipelines.common.clients.postgres import connection
from pipelines.common.config import get_settings
from pipelines.common.logging import get_logger
from pipelines.common.timezone import SEOUL_TIMEZONE
from pipelines.news.repositories.news_cluster_idf import rebuild_idf_tables

logger = get_logger(__name__)


def rebuild_idf() -> dict[str, int]:
    settings = get_settings()
    since = datetime.now(SEOUL_TIMEZONE) - timedelta(days=settings.cluster_idf_days)
    with connection() as conn:
        result = rebuild_idf_tables(conn, since)
    logger.info(
        "[rebuild_idf] %s 이후 문서 %d건 → 토큰 행 %d",
        since.date(),
        result["documents"],
        result["terms"],
    )
    return result
