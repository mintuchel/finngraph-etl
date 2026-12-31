"""task: extract_news_candidates — 엔티티 필터를 통과한 기사에서 후보 삼중항을 뽑는다 (LLM 1단).

뉴스 삼중항 추출 3단계 중 둘째다. news_triple_stages 에 엔티티만 있는 기사를 읽어 후보를 뽑고 같은
행에 남겨 다음 task(evaluate_news_triples)에 넘긴다. 후보가 하나도 없으면 검증할 것이 없으므로
여기서 news.triple_extracted 를 FALSE 로 마킹하고 행을 지운다.

기사 단위로 격리한다. 실패한 기사는 후보가 빈 채로 남아 retry 나 다음 런이 이 단계만 다시 한다 —
엔티티 필터(jev)는 다시 부르지 않는다.
"""

from __future__ import annotations

import asyncio
from functools import partial
from typing import Any

from pipelines.common.clients.postgres import connection
from pipelines.triples.batch import run_stage
from pipelines.triples.nodes.triple_extractor import TripleExtractor
from pipelines.triples.repositories.news_triple_stages import (
    delete_stage,
    save_candidates,
    select_unextracted_items,
)
from pipelines.triples.repositories.news_triples import mark_extracted
from pipelines.triples.workflow import extract_candidates


async def _process_item(extractor: TripleExtractor, item: dict[str, Any]) -> str:
    candidates = await extract_candidates(extractor, item["title"], item["body"], item["entities"])
    with connection() as conn, conn.transaction():
        if not candidates:
            mark_extracted(conn, item["news_id"], False)
            delete_stage(conn, item["news_id"])
            return "no_candidates"
        save_candidates(conn, item["news_id"], candidates)
    return "has_candidates"


async def _run() -> dict[str, int]:
    with connection() as conn:
        items = select_unextracted_items(conn)
    process = partial(_process_item, TripleExtractor()) if items else _process_item
    return await run_stage(
        "extract_news_candidates", items, process, ("has_candidates", "no_candidates")
    )


def extract_news_candidates() -> dict[str, int]:
    return asyncio.run(_run())
