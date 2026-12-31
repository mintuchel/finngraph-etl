"""news_triples 적재 — 뉴스 삼중항 원장 — 와 추출 상태(news.triple_extracted) 기록.

추출 대상 조회와 단계별 중간 결과는 news_triple_stages 저장소에 있다.

Neo4j 는 이 테이블을 따라 동기화한다(synced_at). 근거 문장은 둘 다 저장한다 — 2단이 맥락을 채워
다시 쓴 evidence 와 기사 원문 그대로의 source_sentence. 극성·영향은 저장하지 않는다. 행은
클러스터(사건)·출처 기사·종목을 직접 참조한다 — 본문에서 찾은 종목이 news_stocks 에 없어도
들어간다. 행의 공통 컬럼은 pipelines.triples.rows.triple_row 가 만든다.
"""

from __future__ import annotations

from datetime import date

import psycopg
from psycopg.rows import dict_row

MARK_SQL = "UPDATE news SET triple_extracted = %(has)s WHERE id = %(news_id)s"

INSERT_TRIPLE_SQL = """
INSERT INTO news_triples
       (cluster_id, news_id, subject_stock_id, relation, object_stock_id,
        item, tense, evidence, source_sentence, mentioned_at)
VALUES (%(cluster_id)s, %(news_id)s, %(subject_stock_id)s, %(relation)s, %(object_stock_id)s,
        %(item)s, %(tense)s, %(evidence)s, %(source_sentence)s, %(mentioned_at)s)
ON CONFLICT ON CONSTRAINT uq_news_triples DO NOTHING
"""


def mark_extracted(conn: psycopg.Connection, news_id: int, has_triples: bool) -> None:
    """NULL=미시도이므로 TRUE/FALSE 어느 쪽이든 '시도 완료'다."""
    conn.execute(MARK_SQL, {"news_id": news_id, "has": has_triples})


def insert_triples(
    conn: psycopg.Connection, cluster_id: int, news_id: int, mentioned_at: date, rows: list[dict]
) -> int:
    """새로 들어간 행 수. 같은 클러스터에 이미 있는 (주체, 술어, 객체)는 세지 않는다."""
    inserted = 0
    with conn.cursor() as cur:
        for row in rows:
            cur.execute(
                INSERT_TRIPLE_SQL,
                {"cluster_id": cluster_id, "news_id": news_id, "mentioned_at": mentioned_at, **row},
            )
            inserted += cur.rowcount
    return inserted


RESET_SYNCED_SQL = "UPDATE news_triples SET synced_at = NULL WHERE synced_at IS NOT NULL"


def reset_synced(conn: psycopg.Connection) -> int:
    """모든 행을 미동기화로 되돌린다(그래프 전체 재구축용). 바뀐 행 수."""
    return conn.execute(RESET_SYNCED_SQL).rowcount


SELECT_UNSYNCED_SQL = """
SELECT id, subject_stock_id, relation, object_stock_id
  FROM news_triples
 WHERE synced_at IS NULL
 ORDER BY id
"""

AGGREGATE_RELATIONS_SQL = """
SELECT subject_stock_id, relation, object_stock_id,
       count(*)                                               AS mention_count,
       count(*) FILTER (WHERE tense = 'past_or_present_fact') AS fact_count,
       count(*) FILTER (WHERE tense = 'future_or_planned')    AS planned_count,
       count(*) FILTER (WHERE tense = 'modal_possibility')    AS possible_count,
       min(mentioned_at)                                      AS first_mentioned_at,
       max(mentioned_at)                                      AS last_mentioned_at
  FROM news_triples
 WHERE (subject_stock_id, relation, object_stock_id) IN (
         SELECT * FROM unnest(%(subjects)s::bigint[], %(relations)s::text[], %(objects)s::bigint[])
       )
   AND (synced_at IS NOT NULL OR id = ANY(%(ids)s))
 GROUP BY subject_stock_id, relation, object_stock_id
 ORDER BY subject_stock_id, relation, object_stock_id
"""

MARK_SYNCED_SQL = "UPDATE news_triples SET synced_at = now() WHERE id = ANY(%(ids)s)"

SYNCED_TOTALS_SQL = """
SELECT count(DISTINCT (subject_stock_id, relation, object_stock_id)), count(*)
  FROM news_triples
 WHERE synced_at IS NOT NULL AND relation = ANY(%(relations)s)
"""


def select_unsynced(conn: psycopg.Connection) -> list[dict]:
    """아직 Neo4j 에 반영되지 않은 행의 id 와 간선 키."""
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(SELECT_UNSYNCED_SQL).fetchall()


def aggregate_relations(
    conn: psycopg.Connection, keys: list[tuple[int, str, int]], ids: list[int]
) -> list[dict]:
    """키마다 한 행: 언급 수, 시제별 건수, 첫·마지막 언급일. 키가 없으면 [].

    ids 는 이번에 읽은 미동기화 행의 id — 동기화된 행과 이 행들만 센다.
    """
    if not keys:
        return []
    params = {
        "ids": ids,
        "subjects": [key[0] for key in keys],
        "relations": [key[1] for key in keys],
        "objects": [key[2] for key in keys],
    }
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(AGGREGATE_RELATIONS_SQL, params).fetchall()


def mark_synced(conn: psycopg.Connection, ids: list[int]) -> int:
    """그 id 들만 동기화 완료로 찍는다. 읽은 뒤에 들어온 행은 미동기화로 남아야 한다."""
    return conn.execute(MARK_SYNCED_SQL, {"ids": ids}).rowcount


def synced_totals(conn: psycopg.Connection, relations: list[str]) -> tuple[int, int]:
    """동기화된 행 중 주어진 술어만의 (서로 다른 간선 키 수, 행 수).

    relations 는 그래프에 올리는 술어다 — 그래프의 (간선 수, mention_count 합)과 같아야 한다.
    그래프에 올리지 않는 술어의 행은 synced_at 이 찍혀도 여기에 들어가지 않는다.
    """
    keys, rows = conn.execute(SYNCED_TOTALS_SQL, {"relations": relations}).fetchone()
    return int(keys), int(rows)
