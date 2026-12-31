"""news 테이블 읽기·쓰기. 클러스터 프로필은 news_clusters.py, 연결은 news_stocks.py."""

from __future__ import annotations

from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from pipelines.common.logging import get_logger
from pipelines.news.clustering.document import TermWeights
from pipelines.news.repositories.news_stocks import link_news_stocks, linked_stocks
from pipelines.news.utils.article_fields import parse_pub_date, url_hash

logger = get_logger(__name__)

SELECT_ID_BY_LINK_HASH_SQL = "SELECT id FROM news WHERE link_hash = %(link_hash)s"

INSERT_NEWS_SQL = """
INSERT INTO news (title, body, link, original_link, published_at)
VALUES (%(title)s, %(body)s, %(link)s, %(originallink)s, %(published_at)s)
ON CONFLICT (link_hash) DO NOTHING
RETURNING id
"""

SELECT_UNVECTORIZED_SQL = """
SELECT n.id, n.title, n.body,
       COALESCE(array_agg(s.stock_id ORDER BY s.stock_id)
                FILTER (WHERE s.stock_id IS NOT NULL), '{}')
  FROM news AS n
  LEFT JOIN news_stocks AS s ON s.news_id = n.id
 WHERE n.term_weights IS NULL
 GROUP BY n.id
 ORDER BY n.id
"""
UPDATE_TERM_WEIGHTS_SQL = "UPDATE news SET term_weights = %(terms)s WHERE id = %(news_id)s"

SELECT_UNCLUSTERED_SQL = """
SELECT id, title, term_weights, published_at
  FROM news WHERE cluster_id IS NULL AND term_weights IS NOT NULL
 ORDER BY 4, id
"""

UPDATE_ASSIGNMENT_SQL = """
UPDATE news
   SET cluster_id = %(cluster_id)s,
       cluster_score = %(score)s,
       cluster_features = %(features)s
 WHERE id = %(news_id)s
"""

SELECT_MEMBERS_SQL = """
SELECT cluster_id, id, title, term_weights, length(body),
       published_at
  FROM news WHERE cluster_id = ANY(%(cluster_ids)s)
 ORDER BY cluster_id, 6, id
"""

SELECT_HEADLINES_SQL = """
SELECT cluster_id, title, published_at
  FROM (SELECT cluster_id, title, published_at,
               row_number() OVER (PARTITION BY cluster_id ORDER BY published_at, id) AS position
          FROM news WHERE cluster_id = ANY(%(cluster_ids)s)) AS ranked
 WHERE position <= %(limit)s
 ORDER BY cluster_id, position
"""

SELECT_UNSUMMARIZED_SQL = """
SELECT n.id, n.title, n.body, n.published_at
  FROM news AS n
  JOIN news_clusters AS c ON c.representative_id = n.id
 WHERE c.article_count >= %(promote_size)s AND n.summary IS NULL
 ORDER BY n.id
"""
UPDATE_SUMMARY_SQL = "UPDATE news SET summary = %(summary)s WHERE id = %(id)s"


def insert_news(conn: psycopg.Connection, item: dict[str, Any]) -> dict[str, Any]:
    """본문과 함께 기사 한 건을 넣는다. 같은 기사가 이미 있으면 그 id 로 skipped_existing.

    제목과 본문(`_text`)은 수집 단계(search_collector·text_fetcher)가 정제한 값이다. 여기서는
    비었는지만 확인하고 그대로 저장한다."""
    title = (item.get("title") or "").strip()
    link = (item.get("link") or "").strip()
    originallink = (item.get("originallink") or "").strip()
    if not title:
        raise ValueError("뉴스 제목이 비어있음")
    if not link:
        raise ValueError("뉴스 링크가 비어있음")
    body = (item.get("_text") or "").strip()
    if not body:
        raise ValueError("뉴스 본문이 비어있음")
    published_at = parse_pub_date(item.get("pubDate") or "")

    inserted = conn.execute(
        INSERT_NEWS_SQL,
        {
            "title": title,
            "body": body,
            "link": link,
            "originallink": originallink or None,
            "published_at": published_at,
        },
    ).fetchone()
    if inserted is None:
        existing = conn.execute(
            SELECT_ID_BY_LINK_HASH_SQL, {"link_hash": url_hash(link)}
        ).fetchone()
        return {"id": existing[0], "action": "skipped_existing"}
    return {"id": inserted[0], "action": "inserted"}


def save_news(conn: psycopg.Connection, items: list[dict[str, Any]]) -> dict[str, int]:
    """관련성 판정과 본문 확보가 끝난 기사를 종목 연결(종목 + 유형)과 함께 저장한다.

    저장했거나 이미 있던 item 에 `_news_id` 를 붙인다.

    기사 INSERT 와 news_stocks INSERT 가 같은 SAVEPOINT 다 — 함께 저장되거나 함께 버려진다.
    호출자가 트랜잭션을 연 상태(`with conn.transaction():`)에서 불러야 한다 — 그래야 아래
    블록이 SAVEPOINT 가 되고 커밋은 호출자 몫이 된다. 이미 있던 기사는 첫 저장 때 연결이
    끝났으므로 다시 연결하지 않는다.
    """
    counts = {
        "inserted_count": 0,
        "skipped_existing_count": 0,
        "failed_count": 0,
        "linked_count": 0,
    }
    for item in items:
        try:
            with conn.transaction():
                result = insert_news(conn, item)
                linked = 0
                if result["action"] == "inserted":
                    linked = link_news_stocks(conn, int(result["id"]), linked_stocks(item))
        except Exception as exc:
            counts["failed_count"] += 1
            logger.error("뉴스 저장 실패: %s: %s", type(exc).__name__, exc)
            continue
        item["_news_id"] = int(result["id"])
        counts[f"{result['action']}_count"] += 1
        counts["linked_count"] += linked
    return counts


def select_unvectorized(conn: psycopg.Connection) -> list[dict[str, Any]]:
    """벡터화 대상 전량(id 순). stock_ids 는 news_stocks 의 종목이다(없으면 빈 목록)."""
    return [
        {
            "_news_id": int(news_id),
            "title": title or "",
            "body": body or "",
            "stock_ids": [int(stock_id) for stock_id in stock_ids],
        }
        for news_id, title, body, stock_ids in conn.execute(SELECT_UNVECTORIZED_SQL).fetchall()
    ]


def update_term_weights(conn: psycopg.Connection, news_id: int, term_weights: TermWeights) -> None:
    conn.execute(UPDATE_TERM_WEIGHTS_SQL, {"news_id": news_id, "terms": Jsonb(term_weights)})


def _clustering_row(news_id, title, term_weights, published_at) -> dict[str, Any]:
    return {
        "_news_id": int(news_id),
        "title": title or "",
        "term_weights": term_weights or {},
        "published_at": published_at,
    }


def select_unclustered(conn: psycopg.Connection) -> list[dict[str, Any]]:
    """클러스터 판정 대상 전량(발행 시각순). 기록에 실패해 cluster_id 가 없는 기사도 다시 든다.

    벡터화 전(term_weights NULL) 기사는 대상이 아니다 — vectorize_articles 가 먼저 돈다.
    """
    return [_clustering_row(*row) for row in conn.execute(SELECT_UNCLUSTERED_SQL).fetchall()]


def assign_news(
    conn: psycopg.Connection,
    news_id: int,
    cluster_id: int,
    score: float | None,
    features: dict[str, float] | None,
) -> None:
    """배정과 점수 Γ·피처 7개를 기록한다. 새 클러스터의 첫 기사는 둘 다 None 이다."""
    conn.execute(
        UPDATE_ASSIGNMENT_SQL,
        {
            "news_id": news_id,
            "cluster_id": cluster_id,
            "score": score,
            "features": Jsonb(features) if features is not None else None,
        },
    )


def select_cluster_members(
    conn: psycopg.Connection, cluster_ids: list[int]
) -> dict[int, list[dict[str, Any]]]:
    """클러스터별 멤버 기사(발행 시각순). 대표 선정의 입력이다."""
    if not cluster_ids:
        return {}
    members: dict[int, list[dict[str, Any]]] = {}
    for cluster_id, news_id, title, term_weights, body_length, published_at in conn.execute(
        SELECT_MEMBERS_SQL, {"cluster_ids": list(cluster_ids)}
    ).fetchall():
        members.setdefault(int(cluster_id), []).append(
            {
                "_news_id": int(news_id),
                "title": title or "",
                "term_weights": term_weights or {},
                "body_length": int(body_length or 0),
                "published_at": published_at,
            }
        )
    return members


def select_cluster_headlines(
    conn: psycopg.Connection, cluster_ids: list[int], limit: int
) -> dict[int, list[tuple[str, Any]]]:
    """클러스터별 앞쪽 멤버 limit 건의 (제목, 발행 시각). 발행 시각순이다."""
    if not cluster_ids:
        return {}
    headlines: dict[int, list[tuple[str, Any]]] = {}
    for cluster_id, title, published_at in conn.execute(
        SELECT_HEADLINES_SQL, {"cluster_ids": list(cluster_ids), "limit": limit}
    ).fetchall():
        headlines.setdefault(int(cluster_id), []).append((title or "", published_at))
    return headlines


def select_unsummarized(conn: psycopg.Connection, promote_size: int) -> list[dict[str, Any]]:
    rows = conn.execute(SELECT_UNSUMMARIZED_SQL, {"promote_size": promote_size}).fetchall()
    return [
        {
            "_news_id": int(news_id),
            "title": title or "",
            "_text": body or "",
            "_published_at": published_at,
        }
        for news_id, title, body, published_at in rows
    ]


def update_summary(
    conn: psycopg.Connection, news_id: int, summary: str, points: list[dict[str, str]]
) -> None:
    conn.execute(
        UPDATE_SUMMARY_SQL,
        {"id": news_id, "summary": Jsonb({"summary": summary, "points": points or []})},
    )
