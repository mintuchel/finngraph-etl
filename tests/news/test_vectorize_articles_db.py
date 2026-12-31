"""vectorize_articles 를 실제 DB 로 확인한다 — news_stocks 가 entities 로 들어가고 기사 단위로 커밋된다.

job 이 커넥션을 직접 열어 커밋하므로 db_conn 픽스처(롤백)로는 볼 수 없다. 테스트 기사만 읽도록
조회를 바꾸고 만든 행은 끝에 지운다.
"""

from __future__ import annotations

from contextlib import contextmanager

import psycopg
import pytest

import pipelines.news.jobs.vectorize_articles as vectorize_job
from pipelines.common.config import get_settings
from pipelines.common.failures import FailureRateExceeded
from pipelines.news.repositories import news as news_repo

LINKS = ("https://vec/1", "https://vec/2")
TICKER = "TV0001"


def test_vectorize_writes_stored_fields_and_isolates_failures(monkeypatch):
    url = get_settings().database_url
    try:
        conn = psycopg.connect(url, connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("로컬 ETL DB가 필요하다: docker compose up -d db")
    with conn:
        conn.execute("DELETE FROM news WHERE link = ANY(%s)", (list(LINKS),))
        conn.execute("DELETE FROM stocks WHERE ticker = %s", (TICKER,))
        stock_id = conn.execute(
            "INSERT INTO stocks (name, ticker, exchange) VALUES ('엘앤에프', %s, 'KOSPI') RETURNING id",
            (TICKER,),
        ).fetchone()[0]
        linked = conn.execute(
            "INSERT INTO news (title, body, link, published_at) VALUES (%s, %s, %s, now()) RETURNING id",
            (
                "엘앤에프, 삼성SDI에 양극재 공급 계약",
                "엘앤에프가 삼성SDI에 양극재를 공급한다. " * 10,
                LINKS[0],
            ),
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO news_stocks (news_id, stock_id, type) VALUES (%s, %s, 'deal')",
            (linked, stock_id),
        )
        failing = conn.execute(
            "INSERT INTO news (title, body, link, published_at) VALUES (%s, %s, %s, now()) RETURNING id",
            ("삼성전자 실적 발표", "삼성전자가 실적을 발표했다. " * 10, LINKS[1]),
        ).fetchone()[0]
    conn.close()
    ids = {linked, failing}

    @contextmanager
    def real_connection():
        with psycopg.connect(url) as c:
            yield c

    real_update = news_repo.update_term_weights

    def update_or_fail(conn, news_id, term_weights):
        if news_id == failing:
            raise RuntimeError("boom")
        real_update(conn, news_id, term_weights)

    def only_mine(conn):
        return [r for r in news_repo.select_unvectorized(conn) if r["_news_id"] in ids]

    monkeypatch.setattr(vectorize_job, "connection", real_connection)
    monkeypatch.setattr(vectorize_job, "select_unvectorized", only_mine)
    monkeypatch.setattr(vectorize_job, "update_term_weights", update_or_fail)
    try:
        with pytest.raises(FailureRateExceeded):
            vectorize_job.vectorize_articles()

        with psycopg.connect(url) as check:
            stored = dict(
                check.execute(
                    "SELECT id, term_weights FROM news WHERE id = ANY(%s)", (list(ids),)
                ).fetchall()
            )
        assert set(stored[linked]) == {"title", "body", "entities"}
        assert stored[linked]["entities"] == {str(stock_id): 1.0}
        assert stored[linked]["title"]["삼성sdi"] > 0
        assert stored[failing] is None
    finally:
        with psycopg.connect(url) as cleanup:
            cleanup.execute("DELETE FROM news WHERE link = ANY(%s)", (list(LINKS),))
            cleanup.execute("DELETE FROM stocks WHERE ticker = %s", (TICKER,))
