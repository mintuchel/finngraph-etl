"""task: judge_articles.

후보 기사 청크 하나를 jev 관련성 필터에 보내고 결과를 news_candidates 에 쓴다. 청크 하나가 트랜잭션
하나다 — 판정이 끝난 뒤 한 번에 커밋한다.

대상은 청크의 행 중 판정이 남은 것뿐이다(judged_at NULL, 탈락 아님). 그래서 retry 나 다음 런이
같은 청크를 다시 받아도 이미 판정한 기사는 jev 에 다시 보내지 않는다.

판정에 실패한 기사가 남으면 판정된 기사만 기록하고 task 를 실패시켜, retry 가 남은 기사만 다시
판정하게 한다. 마지막 시도에도 실패하면 그 기사는 탈락으로 적는다(한 기사가 매 런을 실패시키지
않게). 청크 전체가 처음부터 전건 실패하면 jev 장애로 보고 아무것도 적지 않은 채 실패한다 — 행이
판정 대기로 남아 다음 런이 이어받는다. 마지막 시도에 대부분이 실패한 경우도 장애다 — 판정된
기사만 기록하고, 실패한 기사는 탈락으로 적지 않은 채 실패한다.

판정하는 기업은 제목 종목 전부다(행의 title_stocks). 통과한 종목과 유형은 relevance 에 남고, 본문
task 가 news_stocks 로 옮긴다.
"""

from __future__ import annotations

from collections import Counter
from typing import Any

from pipelines.common.clients.jev import latency_summary
from pipelines.common.clients.postgres import connection
from pipelines.common.config import get_settings
from pipelines.common.logging import get_logger
from pipelines.news.repositories.news_candidates import (
    JUDGE_FAILED,
    RELEVANCE,
    mark_judged,
    select_unjudged,
)
from pipelines.news.transformers.filters.relevance_filter import filter_relevant_news

logger = get_logger(__name__)

OUTAGE_MIN_FAILED = 5
OUTAGE_FAILED_RATIO = 0.5


def judge_articles(candidate_ids: list[int], final_attempt: bool = False) -> dict[str, int]:
    """candidate_ids 중 판정이 남은 기사를 판정해 기록한다.

    final_attempt 는 이 task 의 마지막 시도인지다 — 판정에 실패한 기사가 남았을 때 다시 시도할지
    (예외) 탈락으로 적을지를 가른다."""
    if not candidate_ids:
        return {"judged": 0, "passed": 0, "rejected": 0, "failed": 0}

    with connection() as conn:
        items = select_unjudged(conn, candidate_ids)

    relevance = filter_relevant_news(items, max_concurrency=get_settings().llm_max_concurrency)
    link_types = Counter(
        stock["type"] for item in relevance.passed for stock in item["_linked_stocks"]
    )
    logger.info(
        "[judge_articles] 청크 %d건 중 판정 대상 %d → 통과 %d / 무효 %d / 실패 %d,"
        " 통과 종목 유형 %s",
        len(candidate_ids),
        len(items),
        len(relevance.passed),
        len(relevance.invalid),
        len(relevance.failed),
        dict(link_types),
    )
    logger.info("[judge_articles] 관련성 %s", latency_summary(relevance.latencies_ms))

    judged_before = len(items) < len(candidate_ids)
    if items and len(relevance.failed) == len(items) and not judged_before:
        raise RuntimeError(f"관련성 판정 전건 실패 ({len(items)}건) — LLM 장애로 보고 재시도한다")

    outage = (
        len(relevance.failed) >= OUTAGE_MIN_FAILED
        and len(relevance.failed) / len(candidate_ids) > OUTAGE_FAILED_RATIO
    )
    give_up = final_attempt and not outage

    passed = {item["_candidate_id"]: _verdict(item) for item in relevance.passed}
    rejected = {item["_candidate_id"]: RELEVANCE for item in relevance.invalid}
    if give_up:
        rejected |= {item["_candidate_id"]: JUDGE_FAILED for item in relevance.failed}
    with connection() as conn:
        mark_judged(conn, passed, rejected)

    if final_attempt and outage:
        raise RuntimeError(
            f"마지막 시도에 관련성 판정 실패 {len(relevance.failed)}/{len(candidate_ids)}건 —"
            " jev 장애로 보고 탈락으로 적지 않았다. 다음 런이 다시 판정한다"
        )
    if relevance.failed and not final_attempt:
        raise RuntimeError(
            f"관련성 판정 실패 {len(relevance.failed)}건 — 판정된 기사는 기록했다."
            " retry 가 남은 기사만 다시 판정한다"
        )
    if relevance.failed:
        logger.error(
            "[judge_articles] 마지막 시도에도 관련성 판정 실패 %d건 — 탈락으로 적음: %s",
            len(relevance.failed),
            [item["link"] for item in relevance.failed],
        )
    return {
        "judged": len(items),
        "passed": len(passed),
        "rejected": len(rejected),
        "failed": len(relevance.failed),
    }


def _verdict(item: dict[str, Any]) -> list[dict[str, Any]]:
    """통과한 제목 종목을 news_candidates.relevance 에 쓸 모양으로 — 저장에 쓰는 값만 남긴다."""
    return [
        {"stock_id": stock["stock_id"], "type": stock["type"]} for stock in item["_linked_stocks"]
    ]
