"""task: promote_clusters.

멤버가 승격 기준에 닿은 클러스터의 대표를 정하고, 대표가 있는데 이름이 없는 클러스터에
이름을 짓는다. 삼중항 미처리 대표가 남아 있을 때만 DAG 가 삼중항 DAG 를 깨운다(pending_triples).

승격 기록과 제목 생성(LLM 호출)은 클러스터 단위로 격리한다. 지은 제목은 한 트랜잭션으로 쓴다 —
기록이 실패하면 이번 런의 제목이 함께 롤백되고 그 예외가 그대로 올라간다. 두 단계를 다 돌린 뒤
실패율(승격 기록 실패 + 제목 생성 실패)이 10% 를 넘으면 task 를 실패시킨다 — 그때도 승격과 제목은
이미 커밋돼 있고, retry 는 대표나 제목이 없는 클러스터만 다시 본다. 대표를 고를 수 없는
클러스터(본문이 짧음)와 제목 입력이 없는 클러스터는 실패가 아니다."""

from __future__ import annotations

from datetime import datetime, timedelta

from pipelines.common.clients.postgres import connection
from pipelines.common.config import get_settings
from pipelines.common.failures import check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.common.timezone import SEOUL_TIMEZONE
from pipelines.news.clustering.representative import pick_representative
from pipelines.news.repositories.news import select_cluster_headlines, select_cluster_members
from pipelines.news.repositories.news_cluster_idf import load_idf_tables
from pipelines.news.repositories.news_clusters import (
    count_pending_triples,
    select_promotable,
    select_untitled,
    set_representative,
    update_title,
)
from pipelines.news.transformers.cluster_titler import Headline, title_clusters

logger = get_logger(__name__)


def promote_clusters() -> dict[str, int]:
    settings = get_settings()
    started_at = datetime.now(SEOUL_TIMEZONE)
    promoted, promote_failed, promote_attempted = _pick_representatives(settings, started_at)
    titled, title_failed, title_attempted = _title_clusters(settings)
    pending = pending_triples()
    logger.info(
        "[promote_clusters] 승격 %d, 제목 %d, 삼중항 미처리 대표 %d", promoted, titled, pending
    )
    check_failure_rate(promote_failed + title_failed, promote_attempted + title_attempted)
    return {"promoted": promoted, "titled": titled, "pending_triples": pending}


def pending_triples() -> int:
    """삼중항 미처리 대표 수. DAG 의 publish_clusters 가 이 값으로 삼중항 DAG 를 깨울지 정한다."""
    with connection() as conn:
        return count_pending_triples(conn, get_settings().cluster_promote_size)


def _pick_representatives(settings, started_at: datetime) -> tuple[int, int, int]:
    """(승격한 수, 기록에 실패한 수, 대표를 고른 클러스터 수)."""
    since = started_at - timedelta(days=settings.cluster_promote_retry_days)
    with connection() as conn:
        cluster_ids = select_promotable(conn, settings.cluster_promote_size, since)
        if not cluster_ids:
            return 0, 0, 0
        members = select_cluster_members(conn, cluster_ids)
        idf_all = load_idf_tables(conn, ("all",))["all"]

    promoted = failed = attempted = 0
    for cluster_id in cluster_ids:
        rows = members.get(cluster_id, [])
        index = pick_representative(
            [r["term_weights"] for r in rows],
            [r["body_length"] for r in rows],
            idf_all,
            settings.cluster_representative_min_chars,
        )
        if index is None:
            continue
        attempted += 1
        try:
            with connection() as conn:
                if set_representative(conn, cluster_id, rows[index]["_news_id"]):
                    promoted += 1
        except Exception as exc:
            failed += 1
            logger.error(
                "[promote_clusters] 승격 기록 실패(건너뜀): cluster_id=%s %s: %s",
                cluster_id,
                type(exc).__name__,
                exc,
            )
    logger.info(
        "[promote_clusters] 승격 대상 %d → 승격 %d / 실패 %d", len(cluster_ids), promoted, failed
    )
    return promoted, failed, attempted


def _title_clusters(settings) -> tuple[int, int, int]:
    """(제목을 지은 수, 실패한 수, 제목 입력이 있던 클러스터 수)."""
    with connection() as conn:
        cluster_ids = select_untitled(conn, settings.cluster_promote_size)
        if not cluster_ids:
            return 0, 0, 0
        headlines = select_cluster_headlines(conn, cluster_ids, settings.cluster_title_headlines)

    titles = title_clusters(
        {
            cluster_id: [Headline(title, at) for title, at in headlines.get(cluster_id, [])]
            for cluster_id in cluster_ids
        },
        max_concurrency=settings.llm_max_concurrency,
        max_chars=settings.cluster_title_max_chars,
    )
    with connection() as conn:
        for cluster_id, title in titles.items():
            update_title(conn, cluster_id, title)
    attempted = sum(
        1
        for cluster_id in cluster_ids
        if any(title.strip() for title, _ in headlines.get(cluster_id, []))
    )
    failed = attempted - len(titles)
    logger.info(
        "[promote_clusters] 제목 대상 %d → 생성 %d / 실패 %d", len(cluster_ids), len(titles), failed
    )
    return len(titles), failed, attempted
