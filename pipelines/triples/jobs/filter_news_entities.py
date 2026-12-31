"""task: filter_news_entities — 삼중항 미처리 클러스터 대표 기사에서 관계의 끝점이 될 종목을 찾는다.

뉴스 삼중항 추출 3단계 중 첫째다. 제목·본문에서 종목 사전에 걸린 표기를 찾고, 실제로 그 상장사를
가리키는지 jev 로 판정한다. 남은 종목이 2개 이상이면 news_triple_stages 에 엔티티를 남겨 다음
task(extract_news_candidates)에 넘기고, 모자라면 관계가 나올 수 없으므로 여기서
news.triple_extracted 를 FALSE 로 마킹해 끝낸다.

기사 단위로 격리한다. 실패한 기사는 행이 없는 채로 남아 retry 나 다음 런이 다시 판정한다.
"""

from __future__ import annotations

import asyncio
from functools import partial
from typing import Any

from pipelines.common.clients.postgres import connection
from pipelines.common.config import get_settings
from pipelines.triples.batch import run_stage
from pipelines.triples.nodes.entity_filter import EntityFilter
from pipelines.triples.repositories.news_triple_stages import (
    save_entities,
    select_unfiltered_items,
)
from pipelines.triples.repositories.news_triples import mark_extracted
from pipelines.triples.workflow import filter_entities, has_enough_stocks


async def _process_item(entity_filter: EntityFilter, item: dict[str, Any]) -> str:
    found = await filter_entities(entity_filter, item["title"], item["body"])
    with connection() as conn, conn.transaction():
        if not has_enough_stocks(found.entities):
            mark_extracted(conn, item["news_id"], False)
            return "too_few_stocks"
        save_entities(conn, item["news_id"], found.entities)
    return "has_entities"


async def _run() -> dict[str, int]:
    with connection() as conn:
        items = select_unfiltered_items(conn, get_settings().cluster_promote_size)
    entity_filter = EntityFilter()
    try:
        return await run_stage(
            "filter_news_entities",
            items,
            partial(_process_item, entity_filter),
            ("has_entities", "too_few_stocks"),
        )
    finally:
        await entity_filter.aclose()


def filter_news_entities() -> dict[str, int]:
    return asyncio.run(_run())
