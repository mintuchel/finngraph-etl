"""Stock 노드 — 전체 갱신. 매 런 전 종목을 upsert 하고 이번 런에 닿지 않은 노드를 지운다.

함수는 tx(.run 이 있는 Neo4j 트랜잭션)를 받고 커밋하지 않는다. 시세·지표·별칭은 넣지 않는다.
"""

from __future__ import annotations

from datetime import datetime

UPSERT_STOCKS_CYPHER = """
UNWIND $rows AS row
MERGE (s:Stock {stock_id: row.stock_id})
SET s.ticker = row.ticker,
    s.name = row.name,
    s.exchange = row.exchange,
    s.is_krx100 = row.is_krx100,
    s.is_krx300 = row.is_krx300,
    s.is_kosdaq150 = row.is_kosdaq150,
    s.synced_at = $run_at
RETURN count(s) AS n
"""

PRUNE_STOCKS_CYPHER = """
MATCH (s:Stock)
WHERE s.synced_at IS NULL OR s.synced_at <> $run_at
DETACH DELETE s
RETURN count(*) AS n
"""


def upsert_stocks(tx, rows: list[dict], run_at: datetime) -> int:
    """반영한 노드 수."""
    return tx.run(UPSERT_STOCKS_CYPHER, rows=rows, run_at=run_at).single()["n"]


def prune_stocks(tx, run_at: datetime) -> int:
    """이번 런(run_at)에 upsert 되지 않은 Stock 을 지운다. 지운 수."""
    return tx.run(PRUNE_STOCKS_CYPHER, run_at=run_at).single()["n"]
