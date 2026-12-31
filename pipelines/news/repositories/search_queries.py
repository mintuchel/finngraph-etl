"""search_queries 읽기 — 활성 검색 키워드.

검색어('종목명,키워드') 조합은 extractors.search_collector 가 한다."""

from __future__ import annotations

import psycopg

SELECT_ACTIVE_KEYWORDS_SQL = "SELECT keyword FROM search_queries WHERE is_active ORDER BY id"


def select_active_keywords(conn: psycopg.Connection) -> list[str]:
    """is_active 행의 keyword 를 id 순으로. 비어 있으면 빈 목록 — 호출자가 실패로 올린다."""
    return [keyword for (keyword,) in conn.execute(SELECT_ACTIVE_KEYWORDS_SQL).fetchall()]
