"""task: crawl_articles.

판정을 통과한 후보 기사 청크 하나의 본문을 크롤링해 news·news_stocks 에 저장한다. 청크 하나가
트랜잭션 하나다 — 기사 저장과 장부 기록(crawled_at·탈락)을 함께 커밋하므로 둘이 어긋나지 않는다.

대상은 청크의 행 중 판정을 통과했고 본문이 남은 것뿐이다(judged_at 있음, crawled_at NULL, 탈락
아님). retry 나 다음 런이 같은 청크를 다시 받아도 저장이 끝난 기사는 다시 크롤링하지 않는다.

본문이 없거나 기사로 보이지 않는(구독 안내·관련기사 목록·깨진 인코딩) 기사는 탈락으로 적는다.

장애(차단·서버 오류·타임아웃)로 받지 못한 기사는 비율로 판정한다. 언론사마다 호스트가 달라 한 곳의
차단은 전체 문제가 아니므로 임계치 이하면 탈락으로 적고 넘어간다. 임계치를 넘으면 네트워크 쪽
문제로 보고, 받은 기사만 저장한 뒤 task 를 실패시킨다 — 장애 기사는 탈락으로 적지 않아 retry 나
다음 런이 그 기사만 다시 크롤링한다.

기사에 연결되는 종목은 관련성 필터를 통과한 제목 종목뿐이다(행의 relevance). 본문에만 나온 종목과
종목 사이의 관계는 삼중항 파이프라인이 본문에서 따로 뽑는다. 클러스터 판정은 하지 않는다 —
news_articles_cluster DAG 가 cluster_id 없는 기사를 읽어 판정한다.
"""

from __future__ import annotations

from collections import Counter

from pipelines.common.clients.postgres import connection
from pipelines.common.failures import FailureRateExceeded
from pipelines.common.logging import get_logger
from pipelines.news.extractors.text_fetcher import fetch_article_body
from pipelines.news.repositories.news import save_news
from pipelines.news.repositories.news_candidates import (
    NO_BODY,
    SAVE_FAILED,
    mark_crawled,
    mark_rejected,
    select_uncrawled,
)

logger = get_logger(__name__)

OUTAGE_MIN_ARTICLES = 20
OUTAGE_THRESHOLD = 0.3


def crawl_articles(candidate_ids: list[int]) -> dict[str, int]:
    """candidate_ids 중 본문이 남은 기사를 크롤링해 저장한다. 반환값은 새로 저장한 기사·연결 수."""
    if not candidate_ids:
        return {"saved": 0, "linked": 0}

    with connection() as conn:
        items = select_uncrawled(conn, candidate_ids)

    fetched = fetch_article_body(items)
    with_body = [item for item in fetched if item.get("_text")]
    without_body = [item for item in fetched if not item.get("_text")]
    outage = [item for item in without_body if item.get("_fetch_outage")]
    outage_exceeded = (
        len(candidate_ids) >= OUTAGE_MIN_ARTICLES
        and len(outage) / len(candidate_ids) > OUTAGE_THRESHOLD
    )
    dropped = (
        [i for i in without_body if not i.get("_fetch_outage")]
        if outage_exceeded
        else (without_body)
    )
    body_rejected = Counter(
        "outage" if item.get("_fetch_outage") else (item.get("_body_rejected") or "none")
        for item in without_body
    )
    logger.info(
        "[crawl_articles] 청크 %d건 중 본문 대상 %d → 확보 %d (버림 %s)",
        len(candidate_ids),
        len(items),
        len(with_body),
        dict(body_rejected),
    )

    with connection() as conn, conn.transaction():
        counts = save_news(conn, with_body)
        mark_crawled(conn, [item["_candidate_id"] for item in with_body if "_news_id" in item])
        rejected = {item["_candidate_id"]: NO_BODY for item in dropped}
        rejected |= {
            item["_candidate_id"]: SAVE_FAILED for item in with_body if "_news_id" not in item
        }
        mark_rejected(conn, rejected)
    logger.info(
        "[crawl_articles] 저장: 신규 %d / 기존 %d / 실패 %d, 연결 %d행",
        counts["inserted_count"],
        counts["skipped_existing_count"],
        counts["failed_count"],
        counts["linked_count"],
    )
    if outage_exceeded:
        raise FailureRateExceeded(
            f"본문 요청 장애 {len(outage)}/{len(candidate_ids)}건이"
            f" 임계치 {OUTAGE_THRESHOLD:.0%}를 넘음"
            " — 받은 기사는 저장했고, 장애 기사는 본문 대기로 남겼다"
        )
    return {"saved": counts["inserted_count"], "linked": counts["linked_count"]}
