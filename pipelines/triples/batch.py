"""문서 여러 건에 추출 단계 하나를 동시에 돌린다. 출처별 job 이 같이 쓴다."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, TypeVar

from pipelines.common.config import get_settings
from pipelines.common.failures import NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger

logger = get_logger(__name__)

ItemT = TypeVar("ItemT")
ResultT = TypeVar("ResultT")

FAILED = "failed"


async def process_concurrently(
    items: Sequence[ItemT],
    process: Callable[[ItemT], Awaitable[ResultT]],
) -> list[ResultT]:
    """items 마다 process(item) 을 부르고 결과를 입력 순서대로 돌려준다.

    jev·LLM 호출이 전부 I/O 대기라 동시에 돌린다. 상한은 뉴스 필터와 같은 llm_max_concurrency 다.
    process 는 예외를 밖으로 내지 않아야 한다. 한 건의 예외가 gather 를 깨면 나머지 결과를 잃는다.
    """
    semaphore = asyncio.Semaphore(max(1, get_settings().llm_max_concurrency))

    async def bounded(item: ItemT) -> ResultT:
        async with semaphore:
            return await process(item)

    return await asyncio.gather(*(bounded(item) for item in items))


async def run_stage(
    label: str,
    items: Sequence[dict[str, Any]],
    process: Callable[[dict[str, Any]], Awaitable[str]],
    outcomes: Sequence[str],
) -> dict[str, int]:
    """추출 단계 하나를 문서마다 돌리고 결과별 건수를 돌려준다. 단계별 job 이 같이 쓴다.

    process(item) 은 그 단계의 호출과 결과 저장까지 하고 outcomes 중 하나를 돌려준다.
    예외는 문서 단위로 잡아 "failed" 로 센다 — 저장하지 못한 문서는 이 단계의 대상으로 남아 retry 나
    다음 런이 다시 시도한다. NonRetryableError 는 다시 불러도 같은 답이라 그대로 올린다.
    성공한 문서를 모두 저장한 뒤 실패율이 10% 를 넘으면 task 를 실패시킨다.
    """
    stats = {"fetched": len(items), **dict.fromkeys(outcomes, 0), FAILED: 0}
    if not items:
        logger.info("[%s] 대상 없음", label)
        return stats

    async def isolated(item: dict[str, Any]) -> str:
        try:
            return await process(item)
        except NonRetryableError:
            raise
        except Exception as exc:
            logger.warning(
                "[%s] 실패(이 단계의 대상으로 남김): news_id=%s %s: %s",
                label,
                item.get("news_id"),
                type(exc).__name__,
                exc,
            )
            return FAILED

    for outcome in await process_concurrently(items, isolated):
        stats[outcome] += 1
    logger.info("[%s] %s", label, stats)
    check_failure_rate(stats[FAILED], stats["fetched"])
    return stats
