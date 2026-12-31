"""task: vectorize_articles.

term_weights 가 없는 기사 전량에 서브벡터별 TF 토큰 가중치(title·body·entities)를 채운다. 본문
전체를 Kiwi 로 토큰화하는 가장 비싼 단계라 기사당 한 번만 한다. 클러스터 판정(assign_clusters)은
이 값만 읽고, IDF 사전 재구축(rebuild_idf)은 이 값이 있는 기사 전체를 코퍼스로 센다.

기사 단위로 격리한다 — 실패한 기사는 term_weights NULL 로 남고 그동안 판정 대상에서 빠진다. 성공한
기사를 모두 커밋한 뒤 실패율이 10% 를 넘으면 task 를 실패시킨다. retry 는 term_weights 가 없는
기사만 읽으므로 실패분만 다시 본다. 그 뒤에도 남은 기사는 다음 런이 다시 본다. 토큰화는 커넥션을
열기 전에 끝내고 적재만 짧은 트랜잭션으로 한다.
"""

from __future__ import annotations

from pipelines.common.clients.postgres import connection
from pipelines.common.failures import check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.news.clustering.document import TermWeights, build_term_weights
from pipelines.news.repositories.news import select_unvectorized, update_term_weights

logger = get_logger(__name__)

WRITE_CHUNK = 500


def vectorize_articles() -> dict[str, int]:
    with connection() as conn:
        rows = select_unvectorized(conn)
    if not rows:
        logger.info("[vectorize_articles] 대상 없음")
        return {"vectorized": 0, "failed": 0}

    vectorized = failed = 0
    for start in range(0, len(rows), WRITE_CHUNK):
        chunk = rows[start : start + WRITE_CHUNK]
        weights: list[tuple[int, TermWeights]] = []
        for row in chunk:
            try:
                weights.append(
                    (
                        row["_news_id"],
                        build_term_weights(row["title"], row["body"], row["stock_ids"]),
                    )
                )
            except Exception as exc:
                failed += 1
                logger.error(
                    "[vectorize_articles] 토큰화 실패(건너뜀): news_id=%s %s: %s",
                    row["_news_id"],
                    type(exc).__name__,
                    exc,
                )
        with connection() as conn:
            for news_id, term_weights in weights:
                try:
                    with conn.transaction():
                        update_term_weights(conn, news_id, term_weights)
                except Exception as exc:
                    failed += 1
                    logger.error(
                        "[vectorize_articles] 기록 실패(건너뜀): news_id=%s %s: %s",
                        news_id,
                        type(exc).__name__,
                        exc,
                    )
                    continue
                vectorized += 1

    logger.info(
        "[vectorize_articles] 기사 %d건 → 벡터화 %d / 실패 %d", len(rows), vectorized, failed
    )
    check_failure_rate(failed, len(rows))
    return {"vectorized": vectorized, "failed": failed}
