"""task: assign_clusters.

벡터화됐지만 cluster_id 없는 기사를 발행 시각순으로 기존 클러스터에 편입하거나 새로 만든다.

이번 런의 기사만이 아니라 미판정 기사 전부가 대상이다. 클러스터 하나가 트랜잭션 하나라 기록에 실패한
클러스터의 기사는 cluster_id 없이 남는다. 나머지 클러스터를 모두 커밋한 뒤 실패율이 10% 를 넘으면
task 를 실패시킨다 — retry 는 cluster_id 없는 기사만 읽으므로 실패분만 다시 판정한다. 그 뒤에도 남은
기사는 다음 런이 다시 판정한다. IDF 는 news_cluster_idf_terms 를
런 시작에 한 번 읽어 고정한다. 후보는 가장 최신 멤버가 배치 최초 발행 − NEWS_CLUSTER_CANDIDATE_DAYS
이후인 클러스터다.
"""

from __future__ import annotations

from pipelines.common.clients.postgres import connection
from pipelines.common.config import get_settings
from pipelines.common.failures import check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.news.clustering.batch import candidate_since, row_documents
from pipelines.news.clustering.document import with_all
from pipelines.news.clustering.online import (
    ClusterAssignment,
    assign_online,
    top_keywords,
)
from pipelines.news.repositories.news import assign_news, select_unclustered
from pipelines.news.repositories.news_cluster_idf import load_idf_tables
from pipelines.news.repositories.news_clusters import insert_cluster, select_seeds, update_cluster

logger = get_logger(__name__)


def assign_clusters() -> dict[str, int]:
    settings = get_settings()

    with connection() as conn:
        rows = select_unclustered(conn)
        if not rows:
            logger.info("[assign_clusters] 판정 대상 없음")
            return {"articles": 0, "created": 0, "updated": 0, "failed": 0}
        documents, published_ats = row_documents(rows)
        seeds = select_seeds(
            conn,
            candidate_since(published_ats, settings.cluster_candidate_days),
            candidate_since(published_ats, settings.cluster_max_span_days),
        )
        idf_tables = load_idf_tables(conn)

    assignments = assign_online(
        documents,
        published_ats,
        seeds,
        idf_tables,
        text_weights=settings.cluster_text_weights,
        time_weights=settings.cluster_time_weights,
        sigma_hours=settings.cluster_time_sigma_hours,
        threshold=settings.cluster_threshold,
        candidate_days=settings.cluster_candidate_days,
        max_span_days=settings.cluster_max_span_days,
    )

    created = updated = failed = 0
    for assignment in assignments:
        try:
            _record(assignment, rows, settings.cluster_keyword_count)
        except Exception as exc:
            failed += 1
            news_ids = [rows[i]["_news_id"] for i in assignment.members]
            logger.error(
                "[assign_clusters] 기록 실패(건너뜀): cluster=%s news_ids=%s %s: %s",
                assignment.seed.cluster_id if assignment.seed else None,
                news_ids,
                type(exc).__name__,
                exc,
            )
            continue
        if assignment.seed is None:
            created += 1
        else:
            updated += 1

    logger.info(
        "[assign_clusters] 기사 %d건 → 후보 %d개 중 편입 %d / 신규 %d / 실패 %d",
        len(rows),
        len(seeds),
        updated,
        created,
        failed,
    )
    check_failure_rate(failed, len(assignments))
    return {"articles": len(rows), "created": created, "updated": updated, "failed": failed}


def _record(assignment: ClusterAssignment, rows: list[dict], keyword_count: int) -> None:
    """클러스터 하나의 결과를 한 트랜잭션으로 쓴다."""
    keywords = top_keywords(with_all(assignment.centroids)["all"], keyword_count)
    with connection() as conn:
        if assignment.seed is None:
            cluster_id = insert_cluster(
                conn,
                centroids=assignment.centroids,
                article_count=assignment.article_count,
                keywords=keywords,
                first_published_at=assignment.first_published_at,
                mean_published_at=assignment.mean_published_at,
                last_published_at=assignment.last_published_at,
            )
        else:
            cluster_id = assignment.seed.cluster_id
            update_cluster(
                conn,
                cluster_id,
                centroids=assignment.centroids,
                article_count=assignment.article_count,
                keywords=keywords,
                first_published_at=assignment.first_published_at,
                mean_published_at=assignment.mean_published_at,
                last_published_at=assignment.last_published_at,
            )
        for index, score, features in zip(
            assignment.members, assignment.scores, assignment.features, strict=True
        ):
            assign_news(conn, rows[index]["_news_id"], cluster_id, score, features)
