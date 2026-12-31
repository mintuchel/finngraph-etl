"""Event 노드(승격된 뉴스 클러스터) — 전체 갱신. upsert 뒤 이번 런에 닿지 않은 노드를 지운다.

함수는 tx 를 받고 커밋하지 않는다. 요약·키워드·기사 목록은 넣지 않는다 — RDB 에서 읽는다.
"""

from __future__ import annotations

from datetime import UTC, datetime

UPSERT_EVENTS_CYPHER = """
UNWIND $rows AS row
MERGE (e:Event {cluster_id: row.cluster_id})
SET e.title = row.title,
    e.first_published_at = row.first_published_at,
    e.last_published_at = row.last_published_at,
    e.article_count = row.article_count,
    e.synced_at = $run_at
RETURN count(e) AS n
"""

PRUNE_EVENTS_CYPHER = """
MATCH (e:Event)
WHERE e.synced_at IS NULL OR e.synced_at <> $run_at
DETACH DELETE e
RETURN count(*) AS n
"""


def _utc(row: dict) -> dict:
    """시각을 UTC 로 바꾼다 — 드라이버가 시간대 표현에 좌우되지 않고 같은 순간을 저장한다."""
    return {
        **row,
        "first_published_at": row["first_published_at"].astimezone(UTC),
        "last_published_at": row["last_published_at"].astimezone(UTC),
    }


def upsert_events(tx, rows: list[dict], run_at: datetime) -> int:
    """반영한 노드 수."""
    params = [_utc(row) for row in rows]
    return tx.run(UPSERT_EVENTS_CYPHER, rows=params, run_at=run_at).single()["n"]


def prune_events(tx, run_at: datetime) -> int:
    """이번 런(run_at)에 upsert 되지 않은 Event 를 지운다. 지운 수."""
    return tx.run(PRUNE_EVENTS_CYPHER, run_at=run_at).single()["n"]
