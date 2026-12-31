"""Neo4j 스키마 — 유니크 제약·인덱스 보장과 전체 삭제.

    (:Stock {stock_id*})  (:Event {cluster_id*, last_published_at^})     * 유니크, ^ 범위 인덱스

노드 키는 RDB 의 PK 다(stocks.id, news_clusters.id) — Neo4j element_id 를 키로 쓰지 않는다.
"""

from __future__ import annotations

SCHEMA_STATEMENTS = (
    "CREATE CONSTRAINT stock_id_unique IF NOT EXISTS FOR (s:Stock) REQUIRE s.stock_id IS UNIQUE",
    "CREATE CONSTRAINT event_cluster_id_unique IF NOT EXISTS"
    " FOR (e:Event) REQUIRE e.cluster_id IS UNIQUE",
    "CREATE INDEX event_last_published_at IF NOT EXISTS FOR (e:Event) ON (e.last_published_at)",
)

WIPE_CYPHER = "MATCH (n) DETACH DELETE n"


def ensure_schema(session) -> None:
    """제약·인덱스를 보장한다. 스키마 문장은 데이터 트랜잭션과 섞을 수 없어 자동 커밋으로 돌린다."""
    for statement in SCHEMA_STATEMENTS:
        session.run(statement).consume()


def wipe(tx) -> None:
    """모든 노드·간선을 지운다(전체 재구축용). 제약·인덱스는 남는다."""
    tx.run(WIPE_CYPHER).consume()
