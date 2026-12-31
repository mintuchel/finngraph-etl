"""INVOLVED_IN 간선 (Stock → Event) — 전체 갱신. upsert 뒤 이번 런에 닿지 않은 간선을 지운다.

속성은 그 종목을 유형별로 연결한 기사 수 셋이다. 함수는 tx 를 받고 커밋하지 않는다.
"""

from __future__ import annotations

from datetime import datetime

UPSERT_LINKS_CYPHER = """
UNWIND $rows AS row
MATCH (s:Stock {stock_id: row.stock_id}), (e:Event {cluster_id: row.cluster_id})
MERGE (s)-[i:INVOLVED_IN]->(e)
SET i.deal_count = row.deal_count,
    i.risk_count = row.risk_count,
    i.benefit_count = row.benefit_count,
    i.synced_at = $run_at
RETURN count(i) AS n
"""

PRUNE_LINKS_CYPHER = """
MATCH (:Stock)-[i:INVOLVED_IN]->(:Event)
WHERE i.synced_at IS NULL OR i.synced_at <> $run_at
DELETE i
RETURN count(*) AS n
"""


def upsert_links(tx, rows: list[dict], run_at: datetime) -> int:
    """반영된 간선 수. 노드가 없는 행은 빠지므로 len(rows) 보다 작을 수 있다."""
    return tx.run(UPSERT_LINKS_CYPHER, rows=rows, run_at=run_at).single()["n"]


def prune_links(tx, run_at: datetime) -> int:
    """이번 런(run_at)에 upsert 되지 않은 INVOLVED_IN 을 지운다. 지운 수."""
    return tx.run(PRUNE_LINKS_CYPHER, run_at=run_at).single()["n"]
