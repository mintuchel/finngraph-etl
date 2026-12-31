"""로컬 DB 의 기사로 clustering → triples 체인을 DAG 와 같은 코드 경로로 끝까지 돌린다.

파생 상태를 비운 뒤 news_articles_cluster → triples_news_extract 가 부르는 job 함수를 순서대로
호출해 실제 DAG 가 채우는 테이블을 전부 채운다.

    reset        news_triples·news_triple_stages·news_clusters·IDF 두 표 삭제, news 의
                 term_weights·cluster_score·cluster_features·summary·triple_extracted NULL.
                 기사 본문과 news_stocks 는 보존.
                 reset 뒤에는 graph_sync 를 rebuild=true 로 돌린다 — 클러스터 id 가 새로
                 매겨져 Neo4j 의 관계 간선이 원장과 어긋난다(평소 런은 대조에서 실패한다)
    vectorize    vectorize_articles()
    rebuild_idf  rebuild_idf_tables(since=가장 오래된 기사 − 1일). --idf-days 로 바꿀 수 있다
    assign       assign_clusters()
    promote      promote_clusters()      (LLM: 클러스터 제목)
    summarize    summarize_articles()    (LLM: 대표 기사 요약)
    triples      filter_news_entities() → extract_news_candidates() → evaluate_news_triples()
                 (jev·LLM: 대표 기사 삼중항)

    uv run python scripts/run_news_chain.py --dry-run            # 단계별 대상 건수만
    uv run python scripts/run_news_chain.py                      # 전체
    uv run python scripts/run_news_chain.py --from assign        # 중간부터 (reset 없이)

대상 DB 는 .env 의 DATABASE_URL, LLM 은 GOOGLE_API_KEY·GEMINI_* 설정이다. 단계는 각 job 과 같은
단위로 격리되므로 중간에 죽으면 --from 으로 이어서 돌린다. reset 은 --from 이 reset 일 때만 돈다.
job 이 실패율 10% 초과로 실패해도(FailureRateExceeded) 성공분은 커밋돼 있으므로 경고만 남기고 뒤
단계를 계속 돌린다 — DAG 의 all_done 과 같다. 그런 단계가 있었으면 종료 코드가 1 이다.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timedelta

from pipelines.common.clients.postgres import connection
from pipelines.common.config import get_settings
from pipelines.common.failures import FailureRateExceeded
from pipelines.common.logging import get_logger
from pipelines.common.timezone import SEOUL_TIMEZONE
from pipelines.news.repositories.news_cluster_idf import rebuild_idf_tables

logger = get_logger("run_news_chain")

STEPS = (
    "reset",
    "vectorize",
    "rebuild_idf",
    "assign",
    "promote",
    "summarize",
    "triples",
)
RESET_SQL = (
    "DELETE FROM news_triples",
    "DELETE FROM news_triple_stages",
    "DELETE FROM news_clusters",
    "UPDATE news SET term_weights = NULL, cluster_score = NULL, cluster_features = NULL,"
    " summary = NULL, triple_extracted = NULL",
    "DELETE FROM news_cluster_idf_terms",
    "DELETE FROM news_cluster_idf_meta",
)


def reset(dry_run: bool) -> None:
    with connection() as conn:
        counts = conn.execute(
            "SELECT (SELECT count(*) FROM news_triples), (SELECT count(*) FROM news_clusters),"
            " (SELECT count(*) FROM news_cluster_idf_terms),"
            " (SELECT count(*) FROM news WHERE cluster_id IS NOT NULL OR term_weights IS NOT NULL)"
        ).fetchone()
        logger.info(
            "[reset] 삭제 대상: news_triples %d, news_clusters %d, idf_terms %d, news 파생 칼럼 %d",
            *counts,
        )
        if dry_run:
            return
        with conn.transaction():
            for sql in RESET_SQL:
                conn.execute(sql)
    logger.info("[reset] 완료")


def vectorize(dry_run: bool) -> None:
    if dry_run:
        with connection() as conn:
            (count,) = conn.execute(
                "SELECT count(*) FROM news WHERE term_weights IS NULL"
            ).fetchone()
        logger.info("[vectorize] 대상 %d건", count)
        return
    from pipelines.news.jobs.vectorize_articles import vectorize_articles

    logger.info("[vectorize] %s", vectorize_articles())


def rebuild_idf(dry_run: bool, idf_days: int | None) -> None:
    with connection() as conn:
        if idf_days is None:
            (earliest,) = conn.execute("SELECT min(published_at) FROM news").fetchone()
            since = (earliest or datetime.now(SEOUL_TIMEZONE)) - timedelta(days=1)
        else:
            since = datetime.now(SEOUL_TIMEZONE) - timedelta(days=idf_days)
        (count,) = conn.execute(
            "SELECT count(*) FROM news WHERE term_weights IS NOT NULL AND published_at >= %s",
            (since,),
        ).fetchone()
        logger.info("[rebuild_idf] since=%s 코퍼스 %d건", since.date(), count)
        if dry_run:
            return
        result = rebuild_idf_tables(conn, since)
    logger.info("[rebuild_idf] %s", result)


def assign(dry_run: bool) -> None:
    if dry_run:
        with connection() as conn:
            (count,) = conn.execute(
                "SELECT count(*) FROM news WHERE cluster_id IS NULL AND term_weights IS NOT NULL"
            ).fetchone()
        logger.info("[assign] 대상 %d건", count)
        return
    from pipelines.news.jobs.assign_clusters import assign_clusters

    logger.info("[assign] %s", assign_clusters())


def promote(dry_run: bool) -> None:
    if dry_run:
        size = get_settings().cluster_promote_size
        with connection() as conn:
            (count,) = conn.execute(
                "SELECT count(*) FROM news_clusters"
                " WHERE representative_id IS NULL AND article_count >= %s",
                (size,),
            ).fetchone()
        logger.info("[promote] 승격 대상 %d개 (promote_size=%d)", count, size)
        return
    from pipelines.news.jobs.promote_clusters import promote_clusters

    logger.info("[promote] %s", promote_clusters())


def summarize(dry_run: bool) -> None:
    if dry_run:
        size = get_settings().cluster_promote_size
        with connection() as conn:
            (count,) = conn.execute(
                "SELECT count(*) FROM news AS n"
                " JOIN news_clusters AS c ON c.representative_id = n.id"
                " WHERE c.article_count >= %s AND n.summary IS NULL",
                (size,),
            ).fetchone()
        logger.info("[summarize] 대상 %d건", count)
        return
    from pipelines.news.jobs.summarize_articles import summarize_articles

    logger.info("[summarize] %s", summarize_articles())


def triples(dry_run: bool) -> None:
    if dry_run:
        size = get_settings().cluster_promote_size
        with connection() as conn:
            (count,) = conn.execute(
                "SELECT count(*) FROM news AS n"
                " JOIN news_clusters AS c ON c.representative_id = n.id"
                " WHERE c.article_count >= %s AND n.triple_extracted IS NULL",
                (size,),
            ).fetchone()
        logger.info("[triples] 대상 %d건", count)
        return
    from pipelines.triples.jobs.evaluate_news_triples import evaluate_news_triples
    from pipelines.triples.jobs.extract_news_candidates import extract_news_candidates
    from pipelines.triples.jobs.filter_news_entities import filter_news_entities

    logger.info("[triples] 엔티티 필터 %s", filter_news_entities())
    logger.info("[triples] 후보 추출 %s", extract_news_candidates())
    logger.info("[triples] 검증·적재 %s", evaluate_news_triples())


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--from", dest="start", choices=STEPS, default=STEPS[0])
    parser.add_argument("--to", dest="end", choices=STEPS, default=STEPS[-1])
    parser.add_argument("--dry-run", action="store_true", help="단계별 대상 건수만 출력")
    parser.add_argument(
        "--idf-days", type=int, help="IDF 코퍼스 기간(일). 없으면 가장 오래된 기사부터 전체"
    )
    args = parser.parse_args()

    first, last = STEPS.index(args.start), STEPS.index(args.end)
    if first > last:
        parser.error(f"--from {args.start} 이 --to {args.end} 보다 뒤다")
    selected = STEPS[first : last + 1]
    logger.info("단계: %s%s", " → ".join(selected), " (dry-run)" if args.dry_run else "")
    if args.dry_run and len(selected) > 1:
        logger.info("dry-run 의 건수는 현재 DB 기준이다 — 앞 단계가 돌면 뒤 단계 건수는 달라진다")

    exceeded: list[str] = []
    for step in selected:
        try:
            if step == "reset":
                reset(args.dry_run)
            elif step == "vectorize":
                vectorize(args.dry_run)
            elif step == "rebuild_idf":
                rebuild_idf(args.dry_run, args.idf_days)
            elif step == "assign":
                assign(args.dry_run)
            elif step == "promote":
                promote(args.dry_run)
            elif step == "summarize":
                summarize(args.dry_run)
            elif step == "triples":
                triples(args.dry_run)
        except FailureRateExceeded as exc:
            exceeded.append(step)
            logger.warning("[%s] %s — 성공분은 커밋돼 있다. 뒤 단계는 계속 돈다", step, exc)
    if exceeded:
        logger.error("실패율 10%% 를 넘긴 단계: %s", ", ".join(exceeded))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
