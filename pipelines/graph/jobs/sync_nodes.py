"""task: sync_nodes — Stock·Event 노드를 RDB 와 맞춘다(전체 갱신).

전 종목과 승격·제목 있는 클러스터를 upsert 하고, 이번 런에 닿지 않은 노드를 지운다.

rebuild 면 같은 트랜잭션 안에서 그래프를 통째로 비운 뒤 채우고, 커밋한 다음 원장의 synced_at 을
되돌려 뒤 task 들이 간선을 전부 다시 만들게 한다. 원천(RDB)을 먼저 읽어 확인한 뒤에만 지운다 —
읽기가 실패하거나 종목이 0행이면 그래프에 손대지 않는다.
"""

from __future__ import annotations

from datetime import UTC, datetime

from pipelines.common.clients.neo4j import session
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import UpstreamDataMissing
from pipelines.common.logging import get_logger
from pipelines.graph.repositories.event_nodes import prune_events, upsert_events
from pipelines.graph.repositories.stock_nodes import prune_stocks, upsert_stocks
from pipelines.graph.schema import ensure_schema, wipe
from pipelines.news.repositories.news_clusters import select_graph_events
from pipelines.stocks.repositories.stocks import select_graph_stocks
from pipelines.triples.repositories.news_triples import reset_synced

logger = get_logger(__name__)


def sync_nodes(rebuild: bool = False) -> dict[str, int]:
    run_at = datetime.now(UTC)
    with connection() as conn:
        stocks = select_graph_stocks(conn)
        events = select_graph_events(conn)
    if not stocks:
        raise UpstreamDataMissing(
            "stocks 가 비어 있다 — 그래프를 건드리지 않고 멈춘다."
            " stocks_kr_master_sync 를 먼저 실행"
        )

    with session() as graph:
        ensure_schema(graph)
        with graph.begin_transaction() as tx:
            if rebuild:
                wipe(tx)
            stats = {
                "stocks": upsert_stocks(tx, stocks, run_at),
                "events": upsert_events(tx, events, run_at),
                "pruned_stocks": prune_stocks(tx, run_at),
                "pruned_events": prune_events(tx, run_at),
            }
            tx.commit()

    if rebuild:
        with connection() as conn:
            reset = reset_synced(conn)
        logger.info(
            "[sync_nodes] rebuild: 그래프를 비우고 다시 채움, 원장 synced_at 초기화 %d행", reset
        )

    logger.info(
        "[sync_nodes] 종목 %d(RDB %d, 삭제 %d) / 사건 %d(RDB %d, 삭제 %d)",
        stats["stocks"],
        len(stocks),
        stats["pruned_stocks"],
        stats["events"],
        len(events),
        stats["pruned_events"],
    )
    return stats
