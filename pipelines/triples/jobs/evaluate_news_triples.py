"""task: evaluate_news_triples — 후보 삼중항을 검증해 news_triples 에 쓴다 (LLM 2단 + 적재).

뉴스 삼중항 추출 3단계 중 셋째다. news_triple_stages 에 후보가 있는 기사를 읽어 후보마다 성립 여부를
검증하고, 통과한 것을 삼중항으로 바꿔 원장에 적재한다. 적재, news.triple_extracted 마킹, 중간 결과
삭제는 기사마다 한 트랜잭션이다 — 적재가 실패하면 마킹도 남지 않는다.

기사 단위로 격리한다. 실패한 기사는 후보가 남아 있어 retry 나 다음 런이 이 단계만 다시 한다 —
엔티티 필터(jev)와 후보 추출(LLM)은 다시 부르지 않는다.
"""

from __future__ import annotations

import asyncio
from functools import partial
from typing import Any

from pipelines.common.clients.postgres import connection
from pipelines.triples.batch import run_stage
from pipelines.triples.nodes.triple_evaluator import TripleEvaluator
from pipelines.triples.repositories.news_triple_stages import (
    delete_stage,
    select_unevaluated_items,
)
from pipelines.triples.repositories.news_triples import insert_triples, mark_extracted
from pipelines.triples.workflow import evaluate_candidates, triplet_rows


async def _process_item(evaluator: TripleEvaluator, item: dict[str, Any]) -> str:
    news_id = item["news_id"]
    _, triplets = await evaluate_candidates(
        evaluator, item["title"], item["body"], item["candidates"]
    )
    rows = triplet_rows(triplets)
    with connection() as conn, conn.transaction():
        if rows:
            insert_triples(conn, item["cluster_id"], news_id, item["mentioned_at"], rows)
        mark_extracted(conn, news_id, bool(rows))
        delete_stage(conn, news_id)
    return "has_triples" if rows else "no_triples"


async def _run() -> dict[str, int]:
    with connection() as conn:
        items = select_unevaluated_items(conn)
    process = partial(_process_item, TripleEvaluator()) if items else _process_item
    return await run_stage("evaluate_news_triples", items, process, ("has_triples", "no_triples"))


def evaluate_news_triples() -> dict[str, int]:
    return asyncio.run(_run())
