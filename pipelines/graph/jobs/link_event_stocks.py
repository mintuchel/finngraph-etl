"""task: link_event_stocks — INVOLVED_IN 간선을 RDB 와 맞춘다(전체 갱신).

(사건, 종목) 쌍을 다시 계산해 전부 upsert 하고 이번 런에 닿지 않은 간선을 지운다. 노드가 아직 없는
쌍(sync_nodes 가 끝난 뒤 승격된 사건)은 건너뛰고 건수만 남긴다 — 실패가 아니고 다음 런이 채운다.
"""

from __future__ import annotations

from datetime import UTC, datetime

from pipelines.common.clients.neo4j import session
from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.graph.repositories.involved_in import prune_links, upsert_links
from pipelines.news.repositories.news_stocks import select_event_stock_links

logger = get_logger(__name__)


def link_event_stocks() -> dict[str, int]:
    run_at = datetime.now(UTC)
    with connection() as conn:
        links = select_event_stock_links(conn)

    with session() as graph, graph.begin_transaction() as tx:
        merged = upsert_links(tx, links, run_at)
        pruned = prune_links(tx, run_at)
        tx.commit()

    skipped = len(links) - merged
    if skipped:
        logger.warning("[link_event_stocks] 노드가 없어 건너뛴 쌍 %d — 다음 런이 채운다", skipped)
    logger.info(
        "[link_event_stocks] 쌍 %d → 반영 %d / 건너뜀 %d / 삭제 %d",
        len(links),
        merged,
        skipped,
        pruned,
    )
    return {"links": len(links), "merged": merged, "skipped": skipped, "pruned": pruned}
