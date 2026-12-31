"""IDF 사전 저장소 DB 테스트. 재구축은 트랜잭션 안이라 db_conn 롤백으로 지워진다.

발행 시각을 먼 미래(T0)로 잡아 코퍼스(since 이후)에 테스트 행만 들어오게 한다 — 실데이터 전체를
집계하지 않으므로 빠르고, 문서 수·토큰 수를 정확히 단언할 수 있다.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from psycopg.types.json import Jsonb

from pipelines.common.timezone import SEOUL_TIMEZONE
from pipelines.news.clustering.document import FIELDS
from pipelines.news.repositories.news_cluster_idf import load_idf_tables, rebuild_idf_tables

T0 = datetime(2999, 9, 1, 9, tzinfo=SEOUL_TIMEZONE)


def _news(conn, link: str, term_weights: dict | None, published_at=T0) -> int:
    return conn.execute(
        "INSERT INTO news (title, body, link, published_at, term_weights) "
        "VALUES ('제목', '본문', %s, %s, %s) RETURNING id",
        (link, published_at, Jsonb(term_weights) if term_weights is not None else None),
    ).fetchone()[0]


def test_rebuild_counts_documents_per_field_and_all_as_union(db_conn):
    _news(
        db_conn,
        "https://idf/1",
        {"title": {"zz가": 1.0, "zz나": 1.0}, "body": {"zz가": 2.0}, "entities": {"7": 1.0}},
    )
    _news(
        db_conn,
        "https://idf/2",
        {"title": {"zz가": 1.0}, "body": {"zz다": 1.0}, "entities": {"7": 1.0, "8": 1.0}},
    )
    _news(db_conn, "https://idf/3", {"title": {}, "body": {}, "entities": {}})
    _news(db_conn, "https://idf/4", None)
    _news(
        db_conn,
        "https://idf/5",
        {"title": {"zz가": 1.0}, "body": {}, "entities": {}},
        published_at=T0 - timedelta(days=30),
    )

    result = rebuild_idf_tables(db_conn, since=T0 - timedelta(days=1))
    tables = load_idf_tables(db_conn)

    assert set(tables) == set(FIELDS)
    assert tables["title"].document_frequency["zz가"] == 2
    assert tables["title"].document_frequency["zz나"] == 1
    assert tables["body"].document_frequency["zz가"] == 1
    assert tables["body"].document_frequency["zz다"] == 1
    assert tables["all"].document_frequency["zz가"] == 2
    assert tables["all"].document_frequency["zz나"] == 1
    assert tables["all"].document_frequency["zz다"] == 1
    assert tables["entities"].document_frequency["7"] == 2

    only_all = load_idf_tables(db_conn, ("all",))
    assert set(only_all) == {"all"}
    assert only_all["all"].document_frequency == tables["all"].document_frequency
    assert tables["entities"].document_frequency["8"] == 1
    assert tables["title"].article_count == tables["all"].article_count == 3
    assert result == {"documents": 3, "terms": 9}


def test_rebuild_replaces_the_table_wholesale(db_conn):
    db_conn.execute(
        "INSERT INTO news_cluster_idf_terms (field, token, df) VALUES ('title', 'zz옛토큰', 99)"
    )
    _news(db_conn, "https://idf/r1", {"title": {"zz새토큰": 1.0}, "body": {}, "entities": {}})

    rebuild_idf_tables(db_conn, since=T0 - timedelta(days=1))
    first = db_conn.execute("SELECT count(*) FROM news_cluster_idf_terms").fetchone()[0]
    rebuild_idf_tables(db_conn, since=T0 - timedelta(days=1))
    second = db_conn.execute("SELECT count(*) FROM news_cluster_idf_terms").fetchone()[0]

    tables = load_idf_tables(db_conn)
    assert "zz옛토큰" not in tables["title"].document_frequency
    assert tables["title"].document_frequency["zz새토큰"] == 1
    assert first == second
    meta = db_conn.execute("SELECT id, corpus_since FROM news_cluster_idf_meta").fetchall()
    assert len(meta) == 1 and meta[0][1] == T0 - timedelta(days=1)


def test_load_returns_empty_tables_when_meta_missing(db_conn):
    db_conn.execute("DELETE FROM news_cluster_idf_terms")
    db_conn.execute("DELETE FROM news_cluster_idf_meta")

    tables = load_idf_tables(db_conn)

    assert set(tables) == set(FIELDS)
    assert all(t.article_count == 0 and t.document_frequency == {} for t in tables.values())
    assert tables["title"].idf("아무토큰") == 1.0
