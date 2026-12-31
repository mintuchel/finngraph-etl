from __future__ import annotations

import psycopg
import pytest


def _columns(conn, table: str) -> set[str]:
    rows = conn.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_name = %s", (table,)
    ).fetchall()
    return {row[0] for row in rows}


CANDLE_TABLES = [
    "stock_candles_daily",
    "stock_candles_period",
    "theme_candles_daily",
    "theme_candles_period",
]


@pytest.mark.parametrize("table", CANDLE_TABLES)
def test_candles_have_trade_volume_and_trade_value(db_conn, table):
    columns = _columns(db_conn, table)
    assert {"trade_volume", "trade_value"} <= columns
    assert "volume" not in columns


@pytest.mark.parametrize("table", ["stocks", "themes", "hot_themes"])
def test_snapshot_tables_have_no_trade_value(db_conn, table):
    assert not {"trade_value", "trade_volume", "volume"} & _columns(db_conn, table)


def test_fundamentals_are_annual_with_consensus(db_conn):
    columns = _columns(db_conn, "company_fundamentals")
    assert "period_type" not in columns
    assert "fiscal_quarter" not in columns
    assert "is_consensus" in columns


def test_fundamentals_unique_per_company_year(db_conn):
    company_id = db_conn.execute(
        "INSERT INTO companies (name, corp_code) VALUES ('테스트', '99999999') RETURNING id"
    ).fetchone()[0]
    db_conn.execute(
        "INSERT INTO company_fundamentals (company_id, fiscal_year) VALUES (%s, 2024)",
        (company_id,),
    )
    with pytest.raises(psycopg.Error):
        db_conn.execute(
            "INSERT INTO company_fundamentals (company_id, fiscal_year) VALUES (%s, 2024)",
            (company_id,),
        )


def test_stocks_have_snapshot_columns_only(db_conn):
    columns = _columns(db_conn, "stocks")
    expected = {
        "change_rate",
        "per",
        "eps",
        "pbr",
        "bps",
        "roe",
        "week52_high",
        "week52_low",
        "dps",
        "div",
        "change_rate_1w",
        "change_rate_1m",
        "change_rate_3m",
        "change_rate_base_date",
    }
    assert expected <= columns
    assert {"is_krx100", "is_krx300", "is_kosdaq150"} <= columns
    assert not {"open_price", "high_price", "low_price", "close_price", "volume"} & columns


def test_valuations_are_yearly(db_conn):
    columns = _columns(db_conn, "stock_valuations")
    assert "fiscal_year" in columns
    assert "base_date" not in columns


def test_theme_stocks_have_reason(db_conn):
    assert "reason" in _columns(db_conn, "theme_stocks")


@pytest.mark.parametrize("table", ["theme_candles_daily", "theme_candles_period"])
def test_theme_candles_have_change_rate(db_conn, table):
    assert "change_rate" in _columns(db_conn, table)


def test_themes_have_period_change_rate_snapshot(db_conn):
    """stocks 와 같은 기간 등락률 스냅샷. 서버 테마 목록의 w1·m1·m3 가 이 컬럼을 읽게 한다."""
    expected = {"change_rate_1w", "change_rate_1m", "change_rate_3m", "change_rate_base_date"}
    assert expected <= _columns(db_conn, "themes")


INSERT_ALIAS_SQL = "INSERT INTO stock_aliases (stock_id, alias, alias_type) VALUES (%s, %s, %s)"


def _insert_stock(conn, ticker: str) -> int:
    return conn.execute(
        "INSERT INTO stocks (name, ticker, exchange) VALUES (%s, %s, 'KOSPI') RETURNING id",
        (f"테스트{ticker}", ticker),
    ).fetchone()[0]


def _insert_news(conn, link: str, body: str | None = "본문") -> int:
    return conn.execute(
        "INSERT INTO news (title, link, body, published_at) VALUES ('제목', %s, %s, now()) RETURNING id",
        (link, body),
    ).fetchone()[0]


def test_news_has_pipeline_columns(db_conn):
    columns = _columns(db_conn, "news")
    expected = {
        "body",
        "summary",
        "original_link",
        "term_weights",
        "cluster_score",
        "cluster_features",
        "triple_extracted",
        "collected_at",
    }
    assert expected <= columns


def test_news_column_order(db_conn):
    rows = db_conn.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_name = 'news' ORDER BY ordinal_position"
    ).fetchall()
    assert [r[0] for r in rows] == [
        "id",
        "title",
        "body",
        "summary",
        "link",
        "original_link",
        "cluster_id",
        "term_weights",
        "cluster_score",
        "cluster_features",
        "triple_extracted",
        "published_at",
        "collected_at",
        "link_hash",
    ]


def test_news_summary_is_jsonb(db_conn):
    row = db_conn.execute(
        "SELECT data_type FROM information_schema.columns "
        "WHERE table_name = 'news' AND column_name = 'summary'"
    ).fetchone()
    assert row == ("jsonb",)


def test_news_body_is_required(db_conn):
    with pytest.raises(psycopg.Error):
        _insert_news(db_conn, "https://example.com/no-body", body=None)


def test_news_published_at_is_required(db_conn):
    """발행 시각 없는 기사는 저장할 수 없다."""
    with pytest.raises(psycopg.errors.NotNullViolation):
        db_conn.execute(
            "INSERT INTO news (title, link, body) VALUES ('제목', 'https://example.com/no-date', '본문')"
        )


def test_news_clusters_follow_centroid_model(db_conn):
    columns = _columns(db_conn, "news_clusters")
    assert {
        "centroids",
        "article_count",
        "first_published_at",
        "mean_published_at",
        "last_published_at",
    } <= columns
    row = db_conn.execute(
        "INSERT INTO news_clusters (first_published_at, mean_published_at, last_published_at) "
        "VALUES (now(), now(), now()) RETURNING keywords, centroids, article_count"
    ).fetchone()
    assert row == ([], {}, 0)


def test_news_clusters_require_all_three_timestamps(db_conn):
    with pytest.raises(psycopg.Error):
        db_conn.execute(
            "INSERT INTO news_clusters (first_published_at, last_published_at) "
            "VALUES (now(), now())"
        )


def _index_names(conn, table: str) -> set[str]:
    rows = conn.execute(
        "SELECT indexname FROM pg_indexes WHERE tablename = %s", (table,)
    ).fetchall()
    return {row[0] for row in rows}


def test_news_indexes_follow_candidate_model(db_conn):
    """후보 조회 키는 last_published_at 하나다. 미벡터화 조회용 부분 인덱스가 있다."""
    cluster_indexes = _index_names(db_conn, "news_clusters")
    assert "ix_news_clusters_last_published_at" in cluster_indexes
    assert "ix_news_clusters_first_published_at" not in cluster_indexes
    assert {"ix_news_unclustered", "ix_news_unvectorized"} <= _index_names(db_conn, "news")


def test_cluster_score_has_room_for_unnormalized_scores(db_conn):
    """Γ 는 정규화하지 않고 외부 가중치를 그대로 받으므로 numeric(8,6)(최대 99)로는 좁다."""
    precision, scale = db_conn.execute(
        "SELECT numeric_precision, numeric_scale FROM information_schema.columns "
        "WHERE table_name = 'news' AND column_name = 'cluster_score'"
    ).fetchone()
    assert (precision, scale) == (12, 6)


def test_news_cluster_idf_tables(db_conn):
    assert _columns(db_conn, "news_cluster_idf_terms") == {"field", "token", "df"}
    assert _columns(db_conn, "news_cluster_idf_meta") == {
        "id",
        "article_count",
        "corpus_since",
        "built_at",
    }
    db_conn.execute(
        "INSERT INTO news_cluster_idf_terms (field, token, df) VALUES ('title', '테스트토큰', 3)"
    )
    with pytest.raises(psycopg.errors.UniqueViolation):
        db_conn.execute(
            "INSERT INTO news_cluster_idf_terms (field, token, df) VALUES ('title', '테스트토큰', 4)"
        )
    db_conn.rollback()
    with pytest.raises(psycopg.errors.CheckViolation):
        db_conn.execute(
            "INSERT INTO news_cluster_idf_meta (id, article_count, corpus_since, built_at) "
            "VALUES (2, 1, now(), now())"
        )


def test_stock_ticker_is_unique_across_exchanges(db_conn):
    """별칭·금지 목록이 ticker 만으로 종목을 찾으므로, 거래소가 달라도 같은 ticker 는 한 행뿐이다."""
    _insert_stock(db_conn, "T00009")
    with pytest.raises(psycopg.errors.UniqueViolation):
        db_conn.execute(
            "INSERT INTO stocks (name, ticker, exchange) VALUES ('다른시장', 'T00009', 'KOSDAQ')"
        )


def test_stock_aliases_are_unique_across_stocks(db_conn):
    first = _insert_stock(db_conn, "T00001")
    second = _insert_stock(db_conn, "T00002")
    db_conn.execute(INSERT_ALIAS_SQL, (first, "테스트별칭", "ABBR"))
    with pytest.raises(psycopg.Error):
        db_conn.execute(INSERT_ALIAS_SQL, (second, "테스트별칭", "ABBR"))


def test_stock_aliases_accept_variant_type(db_conn):
    stock_id = _insert_stock(db_conn, "T00003")
    db_conn.execute(INSERT_ALIAS_SQL, (stock_id, "테스트 변형", "VARIANT"))


def test_news_candidates_is_one_row_per_article_with_stage_columns(db_conn):
    """수집 후보 장부 — 기사(link)당 한 행에 단계 시각과 탈락 사유를 둔다. 런·종목은 담지 않는다."""
    assert _columns(db_conn, "news_candidates") == {
        "id",
        "link",
        "original_link",
        "title",
        "published_at",
        "title_stocks",
        "title_tokens",
        "collected_at",
        "judged_at",
        "relevance",
        "crawled_at",
        "rejected_by",
        "link_hash",
        "original_link_hash",
    }
    assert {
        "ux_news_candidates_link_hash",
        "ix_news_candidates_original_link_hash",
        "ix_news_candidates_published_at",
        "ix_news_candidates_unfinished",
    } <= _index_names(db_conn, "news_candidates")
    insert = (
        "INSERT INTO news_candidates (link, title, published_at, rejected_by)"
        " VALUES (%s, '제목', now(), %s)"
    )
    db_conn.execute(insert, ("https://schema.test/candidate", None))
    with pytest.raises(psycopg.Error), db_conn.transaction():
        db_conn.execute(insert, ("https://schema.test/candidate", None))
    db_conn.execute(insert, ("https://schema.test/candidate-no-body", "no_body"))
    with pytest.raises(psycopg.Error), db_conn.transaction():
        db_conn.execute(insert, ("https://schema.test/candidate-odd", "whatever"))


def test_news_stocks_have_a_relevance_type(db_conn):
    assert "type" in _columns(db_conn, "news_stocks")
    stock_id = _insert_stock(db_conn, "TYPE01")
    news_id = _insert_news(db_conn, "https://schema.test/news-stocks-type")
    for link_type in ("deal", "risk", "benefit"):
        with db_conn.transaction():
            db_conn.execute(
                "INSERT INTO news_stocks (news_id, stock_id, type) VALUES (%s, %s, %s)",
                (news_id, stock_id, link_type),
            )
            db_conn.execute("DELETE FROM news_stocks WHERE news_id = %s", (news_id,))


def test_news_stocks_type_is_required(db_conn):
    stock_id = _insert_stock(db_conn, "TYPE03")
    news_id = _insert_news(db_conn, "https://schema.test/news-stocks-type-required")
    with pytest.raises(psycopg.errors.NotNullViolation), db_conn.transaction():
        db_conn.execute(
            "INSERT INTO news_stocks (news_id, stock_id) VALUES (%s, %s)", (news_id, stock_id)
        )


@pytest.mark.parametrize("link_type", ["has_deal", "party", ""])
def test_news_stocks_type_is_one_of_the_three_gates(db_conn, link_type):
    stock_id = _insert_stock(db_conn, "TYPE02")
    news_id = _insert_news(db_conn, "https://schema.test/news-stocks-type-check")
    with pytest.raises(psycopg.errors.CheckViolation), db_conn.transaction():
        db_conn.execute(
            "INSERT INTO news_stocks (news_id, stock_id, type) VALUES (%s, %s, %s)",
            (news_id, stock_id, link_type),
        )


NEWS_TRIPLE_COLUMNS = {
    "id",
    "cluster_id",
    "news_id",
    "subject_stock_id",
    "relation",
    "object_stock_id",
    "item",
    "tense",
    "evidence",
    "source_sentence",
    "mentioned_at",
    "synced_at",
    "created_at",
}


def _cluster(conn, news_id: int) -> int:
    cluster_id = conn.execute(
        "INSERT INTO news_clusters (representative_id, article_count, first_published_at,"
        " mean_published_at, last_published_at) VALUES (%s, 3, now(), now(), now()) RETURNING id",
        (news_id,),
    ).fetchone()[0]
    conn.execute("UPDATE news SET cluster_id = %s WHERE id = %s", (cluster_id, news_id))
    return cluster_id


def _insert_triple(conn, cluster_id, news_id, s, o, relation="SUPPLIES_TO", evidence="e") -> int:
    return conn.execute(
        "INSERT INTO news_triples (cluster_id, news_id, subject_stock_id, relation, object_stock_id,"
        " tense, evidence, mentioned_at)"
        " VALUES (%s, %s, %s, %s, %s, 'past_or_present_fact', %s, current_date) RETURNING id",
        (cluster_id, news_id, s, relation, o, evidence),
    ).fetchone()[0]


def _news_with_cluster(conn, link: str) -> tuple[int, int]:
    news_id = _insert_news(conn, link)
    return news_id, _cluster(conn, news_id)


def test_news_triples_columns(db_conn):
    assert _columns(db_conn, "news_triples") == NEWS_TRIPLE_COLUMNS


def test_news_triples_accept_stock_not_linked_to_news(db_conn):
    a, b = _insert_stock(db_conn, "TRP01"), _insert_stock(db_conn, "TRP02")
    news_id, cluster_id = _news_with_cluster(db_conn, "https://schema.test/triples-unlinked")
    _insert_triple(db_conn, cluster_id, news_id, a, b)


def test_news_triples_unique_per_cluster(db_conn):
    a, b = _insert_stock(db_conn, "TRP03"), _insert_stock(db_conn, "TRP04")
    n1, c1 = _news_with_cluster(db_conn, "https://schema.test/triples-uq-1")
    n2, c2 = _news_with_cluster(db_conn, "https://schema.test/triples-uq-2")
    _insert_triple(db_conn, c1, n1, a, b)
    with pytest.raises(psycopg.errors.UniqueViolation), db_conn.transaction():
        _insert_triple(db_conn, c1, n1, a, b)
    _insert_triple(db_conn, c2, n2, a, b)


def test_news_triples_symmetric_order_enforced(db_conn):
    a, b = sorted((_insert_stock(db_conn, "TRP05"), _insert_stock(db_conn, "TRP06")))
    news_id, cluster_id = _news_with_cluster(db_conn, "https://schema.test/triples-sym")
    with pytest.raises(psycopg.errors.CheckViolation), db_conn.transaction():
        _insert_triple(db_conn, cluster_id, news_id, b, a, relation="PARTNERS_WITH")
    _insert_triple(db_conn, cluster_id, news_id, a, b, relation="PARTNERS_WITH")


def test_news_triples_irreflexive(db_conn):
    a = _insert_stock(db_conn, "TRP07")
    news_id, cluster_id = _news_with_cluster(db_conn, "https://schema.test/triples-self")
    with pytest.raises(psycopg.errors.CheckViolation), db_conn.transaction():
        _insert_triple(db_conn, cluster_id, news_id, a, a)


def test_news_triples_new_row_is_unsynced(db_conn):
    a, b = _insert_stock(db_conn, "TRP08"), _insert_stock(db_conn, "TRP09")
    news_id, cluster_id = _news_with_cluster(db_conn, "https://schema.test/triples-sync")
    triple_id = _insert_triple(db_conn, cluster_id, news_id, a, b)
    synced_at = db_conn.execute(
        "SELECT synced_at FROM news_triples WHERE id = %s", (triple_id,)
    ).fetchone()[0]
    assert synced_at is None


def _column_attr(conn, table: str, column: str, attr: str):
    return conn.execute(
        f"SELECT {attr} FROM information_schema.columns WHERE table_name = %s AND column_name = %s",
        (table, column),
    ).fetchone()[0]


@pytest.mark.parametrize("table", ["news_triples"])
def test_triple_tables_require_evidence(db_conn, table):
    assert _column_attr(db_conn, table, "evidence", "is_nullable") == "NO"


@pytest.mark.parametrize("table", ["news_triples"])
def test_triple_tables_track_sync(db_conn, table):
    assert f"ix_{table}_unsynced" in _index_names(db_conn, table)
    assert _column_attr(db_conn, table, "synced_at", "column_default") is None


def test_hot_themes_unique_per_trade_date(db_conn):
    theme_id = db_conn.execute(
        "INSERT INTO themes (name) VALUES ('테스트테마') RETURNING id"
    ).fetchone()[0]
    db_conn.execute(
        "INSERT INTO hot_themes (trade_date, theme_id) VALUES (CURRENT_DATE, %s)",
        (theme_id,),
    )
    with pytest.raises(psycopg.Error):
        db_conn.execute(
            "INSERT INTO hot_themes (trade_date, theme_id) VALUES (CURRENT_DATE, %s)",
            (theme_id,),
        )


@pytest.mark.parametrize("keyword", ["  ", " 공급", "공급 "])
def test_search_queries_reject_blank_or_padded_keyword(db_conn, keyword):
    """패딩을 허용하면 '공급' 과 '공급 ' 이 UNIQUE 를 통과해 종목마다 같은 검색을 두 번 한다."""
    with pytest.raises(psycopg.errors.CheckViolation):
        db_conn.execute("INSERT INTO search_queries (keyword) VALUES (%s)", (keyword,))


def test_search_queries_reject_name_placeholder(db_conn):
    """키워드에 서식('{name},공급')을 넣으면 검색어가 '삼성전자,{name},공급' 이 된다."""
    with pytest.raises(psycopg.errors.CheckViolation):
        db_conn.execute("INSERT INTO search_queries (keyword) VALUES ('{name},공급')")


def test_search_queries_keyword_is_unique(db_conn):
    with pytest.raises(psycopg.errors.UniqueViolation):
        db_conn.execute("INSERT INTO search_queries (keyword) VALUES ('특징주')")


def test_news_triples_keep_the_verbatim_source_sentence(db_conn):
    assert _column_attr(db_conn, "news_triples", "source_sentence", "is_nullable") == "YES"
    assert _column_attr(db_conn, "news_triples", "source_sentence", "data_type") == "text"


RESEARCH_COLUMNS = {
    "id",
    "nid",
    "stock_id",
    "broker_code",
    "broker_name",
    "title",
    "content",
    "body",
    "opinion_type",
    "opinion_text",
    "goal_price",
    "prev_goal_price",
    "price_at_write_date",
    "read_count",
    "attach_url",
    "attach_name",
    "write_date",
    "collected_at",
}

INSERT_RESEARCH_SQL = """
INSERT INTO researches (nid, stock_id, broker_code, broker_name, title, content, write_date)
VALUES (%s, %s, '61', 'iM증권', '제목', '<p>본문</p>', '2026-11-20')
"""


def test_researches_columns(db_conn):
    assert _columns(db_conn, "researches") == RESEARCH_COLUMNS


def test_research_triples_table_does_not_exist(db_conn):
    assert _columns(db_conn, "research_triples") == set()


def test_researches_nid_is_unique(db_conn):
    stock_id = _insert_stock(db_conn, "RSC01")
    db_conn.execute(INSERT_RESEARCH_SQL, (-1, stock_id))
    with pytest.raises(psycopg.errors.UniqueViolation):
        db_conn.execute(INSERT_RESEARCH_SQL, (-1, stock_id))
