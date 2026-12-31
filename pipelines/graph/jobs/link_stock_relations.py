"""task: link_stock_relations — 원장(news_triples)의 미동기화 행을 관계 간선에 반영한다(증분).

    1. synced_at IS NULL 인 행의 id 와 (주체, 술어, 객체) 키를 읽는다
    2. 그래프에 올리는 술어의 키들에 대해 원장을 집계한다 (이미 동기화된 행 + 1에서 읽은 행)
    3. Neo4j 에 키마다 간선을 MERGE 하고 집계값으로 덮어쓴다 → 커밋
    4. 1에서 읽은 id 들만 synced_at 을 찍는다 — 그래프에 올리지 않는 술어(제휴)의 행도 찍는다
    5. 대조: 동기화된 원장(올리는 술어만)과 그래프의 (간선 수, 언급 수 합)이 같은지 본다

Neo4j 에 먼저 쓰고 그 뒤에 synced_at 을 찍는다. 4가 실패해도 다음 런이 같은 값을 다시 쓸 뿐이다.
3에서 종목 노드가 없어 간선이 덜 만들어지면 커밋하지 않고 실패한다 — synced_at 이 찍히지 않는다.
대조는 미동기화 행이 없던 런에도 한다: 증분이라 원장 행이 지워진 것(reset)을 스스로 알 수 없다.

제휴(PARTNERS_WITH)는 원장에만 두고 간선을 만들지 않는다(stock_relations.UNPROJECTED_RELATIONS).
그 행에도 synced_at 을 찍는 것은 "이 잡이 처리했다"는 표시다 — 찍지 않으면 매 런 다시 읽힌다.
"""

from __future__ import annotations

from pipelines.common.clients.neo4j import session
from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.graph.repositories.stock_relations import (
    RELATION_TYPES,
    relation_totals,
    upsert_relations,
)
from pipelines.triples.repositories.news_triples import (
    aggregate_relations,
    mark_synced,
    select_unsynced,
    synced_totals,
)

logger = get_logger(__name__)


class GraphOutOfSync(RuntimeError):
    """그래프의 관계 간선이 원장과 맞지 않는다."""


def link_stock_relations() -> dict[str, int]:
    with connection() as conn:
        unsynced = select_unsynced(conn)
        projected = [row for row in unsynced if row["relation"] in RELATION_TYPES]
        keys = sorted(
            {
                (row["subject_stock_id"], row["relation"], row["object_stock_id"])
                for row in projected
            }
        )
        relations = aggregate_relations(conn, keys, [row["id"] for row in projected])
    ids = [row["id"] for row in unsynced]
    skipped = len(unsynced) - len(projected)
    merged = marked = 0

    with session() as graph:
        if keys:
            with graph.begin_transaction() as tx:
                merged = upsert_relations(tx, relations)
                if merged != len(keys):
                    raise GraphOutOfSync(
                        f"관계 간선 {len(keys)}개 중 {merged}개만 반영됐다 — 종목 노드가 없는 키가"
                        f" {len(keys) - merged}개다. sync_nodes 가 먼저 성공했는지 확인한다"
                    )
                tx.commit()
        if ids:
            with connection() as conn:
                marked = mark_synced(conn, ids)

        with connection() as conn:
            ledger = synced_totals(conn, list(RELATION_TYPES))
        graph_totals = relation_totals(graph)

    logger.info(
        "[link_stock_relations] 미동기화 %d행(그래프에 안 올리는 술어 %d행) / 키 %d → 간선 반영 %d"
        " / synced_at %d행 / 대조 원장 %s 그래프 %s",
        len(unsynced),
        skipped,
        len(keys),
        merged,
        marked,
        ledger,
        graph_totals,
    )
    if ledger != graph_totals:
        raise GraphOutOfSync(
            f"관계 간선이 원장과 다르다: 원장(간선 키, 행) {ledger} / 그래프(간선, 언급 수 합)"
            f" {graph_totals}. graph_sync 를 rebuild=true 로 다시 돌린다"
        )
    return {
        "unsynced": len(unsynced),
        "skipped": skipped,
        "keys": len(keys),
        "merged": merged,
        "marked": marked,
    }
