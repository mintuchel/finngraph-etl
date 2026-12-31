"""news_cluster_idf_terms · news_cluster_idf_meta 읽기·쓰기 — 클러스터 판정용 고정 IDF 사전.

rebuild_idf_tables 가 코퍼스(since 이후, term_weights 있는 뉴스 전체)를 서브벡터 필드별로 집계해 한
트랜잭션에서 통째로 교체한다. 판정 런은 load_idf_tables 로 시작 때 한 번 읽어 런 내내 고정한다.
"""

from __future__ import annotations

from datetime import datetime

import psycopg

from pipelines.news.clustering.document import FIELDS, STORED_FIELDS
from pipelines.news.clustering.vectorize import IdfTable, IdfTables

_CORPUS_WHERE = "WHERE n.term_weights IS NOT NULL AND n.published_at >= %(since)s"

DELETE_TERMS_SQL = "DELETE FROM news_cluster_idf_terms"

INSERT_FIELD_SQL = f"""
INSERT INTO news_cluster_idf_terms (field, token, df)
SELECT %(field)s, term.token, count(*)
  FROM news AS n
 CROSS JOIN LATERAL jsonb_object_keys(COALESCE(n.term_weights -> %(field)s::text, '{{}}'::jsonb))
       AS term(token)
 {_CORPUS_WHERE}
 GROUP BY term.token
"""

INSERT_ALL_SQL = f"""
INSERT INTO news_cluster_idf_terms (field, token, df)
SELECT 'all', term.token, count(*)
  FROM news AS n
 CROSS JOIN LATERAL (
       SELECT jsonb_object_keys(COALESCE(n.term_weights -> 'title', '{{}}'::jsonb))
       UNION
       SELECT jsonb_object_keys(COALESCE(n.term_weights -> 'body', '{{}}'::jsonb))
 ) AS term(token)
 {_CORPUS_WHERE}
 GROUP BY term.token
"""

COUNT_DOCUMENTS_SQL = f"SELECT count(*) FROM news AS n {_CORPUS_WHERE}"

UPSERT_META_SQL = """
INSERT INTO news_cluster_idf_meta (id, article_count, corpus_since, built_at)
VALUES (1, %(article_count)s, %(since)s, now())
ON CONFLICT (id) DO UPDATE
   SET article_count = EXCLUDED.article_count,
       corpus_since = EXCLUDED.corpus_since,
       built_at = EXCLUDED.built_at
"""

SELECT_META_SQL = "SELECT article_count FROM news_cluster_idf_meta WHERE id = 1"
SELECT_TERMS_SQL = (
    "SELECT field, token, df FROM news_cluster_idf_terms WHERE field = ANY(%(fields)s)"
)


def rebuild_idf_tables(conn: psycopg.Connection, since: datetime) -> dict[str, int]:
    """표를 지우고 코퍼스를 다시 집계한다. 한 트랜잭션(호출자 트랜잭션 안이면 SAVEPOINT)이다."""
    terms = 0
    with conn.transaction():
        conn.execute(DELETE_TERMS_SQL)
        for field in STORED_FIELDS:
            terms += conn.execute(INSERT_FIELD_SQL, {"field": field, "since": since}).rowcount
        terms += conn.execute(INSERT_ALL_SQL, {"since": since}).rowcount
        (article_count,) = conn.execute(COUNT_DOCUMENTS_SQL, {"since": since}).fetchone()
        conn.execute(UPSERT_META_SQL, {"article_count": int(article_count), "since": since})
    return {"terms": terms, "documents": int(article_count)}


def load_idf_tables(conn: psycopg.Connection, fields: tuple[str, ...] = FIELDS) -> IdfTables:
    """fields(기본 FIELDS 네 필드)의 IdfTable. 표가 없으면(최초) 모두 빈 표 — 모든 토큰이 df=0 이다.

    대표 선정처럼 한 필드만 쓰는 쪽은 그 필드만 읽는다 — 행 수가 필드 수만큼 줄어든다."""
    meta = conn.execute(SELECT_META_SQL).fetchone()
    if meta is None:
        return {field: IdfTable() for field in fields}
    article_count = int(meta[0])
    frequencies: dict[str, dict[str, int]] = {field: {} for field in fields}
    for field, token, df in conn.execute(SELECT_TERMS_SQL, {"fields": list(fields)}).fetchall():
        frequencies[field][token] = int(df)
    return {
        field: IdfTable(document_frequency=frequencies[field], article_count=article_count)
        for field in fields
    }
