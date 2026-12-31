from __future__ import annotations

from pipelines.news.repositories.search_queries import select_active_keywords


def test_select_active_keywords_returns_active_rows_in_id_order(db_conn):
    db_conn.execute(
        "INSERT INTO search_queries (keyword, is_active) VALUES"
        " ('테스트활성1', true), ('테스트비활성', false), ('테스트활성2', true)"
    )

    keywords = select_active_keywords(db_conn)

    assert [k for k in keywords if k.startswith("테스트")] == ["테스트활성1", "테스트활성2"]
