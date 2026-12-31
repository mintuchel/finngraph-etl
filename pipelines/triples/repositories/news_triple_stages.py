"""news_triple_stages — 뉴스 삼중항 추출의 단계별 중간 결과와 단계마다의 대상 조회.

추출은 task 3개로 나뉜다. 단계 사이의 결과를 이 테이블이 넘긴다 — 뒤 단계가 실패해도 앞 단계의
jev·LLM 호출을 다시 하지 않는다.

    행 없음              엔티티 필터 전  (filter_news_entities 대상)
    candidates IS NULL   후보 추출 전    (extract_news_candidates 대상)
    candidates 있음      검증·적재 전    (evaluate_news_triples 대상)

기사가 끝까지 처리되면(news.triple_extracted 기록) 행을 지운다. 어느 단계든 대상은 아직 미시도
(triple_extracted IS NULL)인 클러스터 대표 기사다.
"""

from __future__ import annotations

from typing import Any

import psycopg
from psycopg.types.json import Jsonb
from pydantic import TypeAdapter

from pipelines.triples.models import CandidateTriple, Entity

_ENTITIES = TypeAdapter(list[Entity])
_CANDIDATES = TypeAdapter(list[CandidateTriple])

SELECT_UNFILTERED_SQL = """
SELECT n.id, n.title, n.body
  FROM news AS n
  JOIN news_clusters AS c ON c.representative_id = n.id
 WHERE n.triple_extracted IS NULL AND c.article_count >= %(promote_size)s
   AND NOT EXISTS (SELECT 1 FROM news_triple_stages AS s WHERE s.news_id = n.id)
 ORDER BY n.id
"""

SELECT_UNEXTRACTED_SQL = """
SELECT n.id, n.title, n.body, s.entities
  FROM news_triple_stages AS s
  JOIN news AS n ON n.id = s.news_id
  JOIN news_clusters AS c ON c.representative_id = n.id
 WHERE s.candidates IS NULL AND n.triple_extracted IS NULL
 ORDER BY n.id
"""

SELECT_UNEVALUATED_SQL = """
SELECT n.id, c.id AS cluster_id, n.title, n.body, n.published_at::date AS mentioned_at,
       s.candidates
  FROM news_triple_stages AS s
  JOIN news AS n ON n.id = s.news_id
  JOIN news_clusters AS c ON c.representative_id = n.id
 WHERE s.candidates IS NOT NULL AND n.triple_extracted IS NULL
 ORDER BY n.id
"""

SAVE_ENTITIES_SQL = """
INSERT INTO news_triple_stages (news_id, entities) VALUES (%(news_id)s, %(entities)s)
ON CONFLICT (news_id) DO UPDATE SET entities = EXCLUDED.entities, candidates = NULL
"""
SAVE_CANDIDATES_SQL = (
    "UPDATE news_triple_stages SET candidates = %(candidates)s WHERE news_id = %(news_id)s"
)
DELETE_SQL = "DELETE FROM news_triple_stages WHERE news_id = %(news_id)s"


def select_unfiltered_items(conn: psycopg.Connection, promote_size: int) -> list[dict[str, Any]]:
    rows = conn.execute(SELECT_UNFILTERED_SQL, {"promote_size": promote_size}).fetchall()
    return [
        {"news_id": int(news_id), "title": title or "", "body": body}
        for news_id, title, body in rows
    ]


def save_entities(conn: psycopg.Connection, news_id: int, entities: list[Entity]) -> None:
    conn.execute(
        SAVE_ENTITIES_SQL,
        {"news_id": news_id, "entities": Jsonb(_ENTITIES.dump_python(entities))},
    )


def select_unextracted_items(conn: psycopg.Connection) -> list[dict[str, Any]]:
    rows = conn.execute(SELECT_UNEXTRACTED_SQL).fetchall()
    return [
        {
            "news_id": int(news_id),
            "title": title or "",
            "body": body,
            "entities": _ENTITIES.validate_python(entities),
        }
        for news_id, title, body, entities in rows
    ]


def save_candidates(
    conn: psycopg.Connection, news_id: int, candidates: list[CandidateTriple]
) -> None:
    conn.execute(
        SAVE_CANDIDATES_SQL,
        {"news_id": news_id, "candidates": Jsonb(_CANDIDATES.dump_python(candidates))},
    )


def select_unevaluated_items(conn: psycopg.Connection) -> list[dict[str, Any]]:
    rows = conn.execute(SELECT_UNEVALUATED_SQL).fetchall()
    return [
        {
            "news_id": int(news_id),
            "cluster_id": int(cluster_id),
            "title": title or "",
            "body": body,
            "mentioned_at": mentioned_at,
            "candidates": _CANDIDATES.validate_python(candidates),
        }
        for news_id, cluster_id, title, body, mentioned_at, candidates in rows
    ]


def delete_stage(conn: psycopg.Connection, news_id: int) -> None:
    conn.execute(DELETE_SQL, {"news_id": news_id})
