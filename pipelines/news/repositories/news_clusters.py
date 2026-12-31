"""news_clusters 읽기·쓰기. 멤버 기사(news) 쪽 기록은 news.py 의 assign_news 가 한다."""

from __future__ import annotations

from datetime import datetime

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from pipelines.news.clustering.document import STORED_FIELDS
from pipelines.news.clustering.online import ClusterSeed

SELECT_SEEDS_SQL = """
SELECT id, centroids, article_count, first_published_at, mean_published_at, last_published_at
  FROM news_clusters
 WHERE last_published_at >= %(since)s AND first_published_at >= %(first_since)s
 ORDER BY id
"""

SELECT_SEED_DOCUMENTS_SQL = """
SELECT cluster_id, term_weights
  FROM news WHERE cluster_id = ANY(%(cluster_ids)s) AND term_weights IS NOT NULL
 ORDER BY cluster_id, published_at, id
"""

INSERT_CLUSTER_SQL = """
INSERT INTO news_clusters
       (centroids, article_count, keywords,
        first_published_at, mean_published_at, last_published_at)
VALUES (%(centroids)s, %(article_count)s, %(keywords)s,
        %(first_published_at)s, %(mean_published_at)s, %(last_published_at)s)
RETURNING id
"""

UPDATE_CLUSTER_SQL = """
UPDATE news_clusters
   SET centroids = %(centroids)s,
       article_count = %(article_count)s,
       keywords = %(keywords)s,
       first_published_at = LEAST(first_published_at, %(first_published_at)s),
       mean_published_at = %(mean_published_at)s,
       last_published_at = GREATEST(last_published_at, %(last_published_at)s),
       updated_at = now()
 WHERE id = %(cluster_id)s
"""

SELECT_PROMOTABLE_SQL = """
SELECT id FROM news_clusters
 WHERE representative_id IS NULL AND article_count >= %(promote_size)s AND updated_at >= %(since)s
 ORDER BY id
"""

SET_REPRESENTATIVE_SQL = """
UPDATE news_clusters AS c
   SET representative_id = %(news_id)s, updated_at = now()
 WHERE c.id = %(cluster_id)s AND c.representative_id IS NULL
   AND EXISTS (SELECT 1 FROM news WHERE id = %(news_id)s AND cluster_id = c.id)
"""

SELECT_UNTITLED_SQL = """
SELECT id FROM news_clusters
 WHERE representative_id IS NOT NULL AND title IS NULL AND article_count >= %(promote_size)s
 ORDER BY id
"""
UPDATE_TITLE_SQL = (
    "UPDATE news_clusters SET title = %(title)s, updated_at = now() WHERE id = %(cluster_id)s"
)

COUNT_PENDING_TRIPLES_SQL = """
SELECT count(*)
  FROM news AS n JOIN news_clusters AS c ON c.representative_id = n.id
 WHERE n.triple_extracted IS NULL AND c.article_count >= %(promote_size)s
"""


def _centroids(stored: dict | None) -> dict[str, dict[str, float]]:
    """jsonb 서브벡터(centroids·term_weights)를 저장 필드 세 개가 모두 있는 float dict 로."""
    return {
        field: {token: float(weight) for token, weight in ((stored or {}).get(field) or {}).items()}
        for field in STORED_FIELDS
    }


def select_seeds(
    conn: psycopg.Connection, since: datetime, first_since: datetime
) -> list[ClusterSeed]:
    """후보 클러스터와 그 멤버 기사의 term_weights(발행 시각순)."""
    rows = conn.execute(SELECT_SEEDS_SQL, {"since": since, "first_since": first_since}).fetchall()
    if not rows:
        return []
    documents: dict[int, list[dict[str, dict[str, float]]]] = {}
    for cluster_id, term_weights in conn.execute(
        SELECT_SEED_DOCUMENTS_SQL, {"cluster_ids": [int(row[0]) for row in rows]}
    ).fetchall():
        documents.setdefault(int(cluster_id), []).append(_centroids(term_weights))
    return [
        ClusterSeed(
            cluster_id=int(cluster_id),
            centroids=_centroids(centroids),
            article_count=int(article_count),
            first_published_at=first,
            mean_published_at=mean,
            last_published_at=last,
            documents=documents.get(int(cluster_id), []),
        )
        for cluster_id, centroids, article_count, first, mean, last in rows
    ]


def insert_cluster(
    conn: psycopg.Connection,
    *,
    centroids: dict[str, dict[str, float]],
    article_count: int,
    keywords: list[str],
    first_published_at: datetime,
    mean_published_at: datetime,
    last_published_at: datetime,
) -> int:
    (cluster_id,) = conn.execute(
        INSERT_CLUSTER_SQL,
        {
            "centroids": Jsonb(centroids),
            "article_count": article_count,
            "keywords": keywords,
            "first_published_at": first_published_at,
            "mean_published_at": mean_published_at,
            "last_published_at": last_published_at,
        },
    ).fetchone()
    return int(cluster_id)


def update_cluster(
    conn: psycopg.Connection,
    cluster_id: int,
    *,
    centroids: dict[str, dict[str, float]],
    article_count: int,
    keywords: list[str],
    first_published_at: datetime,
    mean_published_at: datetime,
    last_published_at: datetime,
) -> None:
    conn.execute(
        UPDATE_CLUSTER_SQL,
        {
            "cluster_id": cluster_id,
            "centroids": Jsonb(centroids),
            "article_count": article_count,
            "keywords": keywords,
            "first_published_at": first_published_at,
            "mean_published_at": mean_published_at,
            "last_published_at": last_published_at,
        },
    )


def select_promotable(conn: psycopg.Connection, promote_size: int, since: datetime) -> list[int]:
    rows = conn.execute(
        SELECT_PROMOTABLE_SQL, {"promote_size": promote_size, "since": since}
    ).fetchall()
    return [int(cluster_id) for (cluster_id,) in rows]


def set_representative(conn: psycopg.Connection, cluster_id: int, news_id: int) -> bool:
    return (
        conn.execute(
            SET_REPRESENTATIVE_SQL, {"cluster_id": cluster_id, "news_id": news_id}
        ).rowcount
        == 1
    )


def select_untitled(conn: psycopg.Connection, promote_size: int) -> list[int]:
    return [
        int(cluster_id)
        for (cluster_id,) in conn.execute(
            SELECT_UNTITLED_SQL, {"promote_size": promote_size}
        ).fetchall()
    ]


def update_title(conn: psycopg.Connection, cluster_id: int, title: str) -> None:
    conn.execute(UPDATE_TITLE_SQL, {"cluster_id": cluster_id, "title": title})


def count_pending_triples(conn: psycopg.Connection, promote_size: int) -> int:
    return conn.execute(COUNT_PENDING_TRIPLES_SQL, {"promote_size": promote_size}).fetchone()[0]


GRAPH_EVENT_WHERE = "representative_id IS NOT NULL AND title IS NOT NULL"

SELECT_GRAPH_EVENTS_SQL = f"""
SELECT id AS cluster_id, title, first_published_at, last_published_at, article_count
  FROM news_clusters
 WHERE {GRAPH_EVENT_WHERE}
 ORDER BY id
"""


def select_graph_events(conn: psycopg.Connection) -> list[dict]:
    """Event 노드로 올릴 클러스터. 키는 노드 속성 이름과 같다."""
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(SELECT_GRAPH_EVENTS_SQL).fetchall()
