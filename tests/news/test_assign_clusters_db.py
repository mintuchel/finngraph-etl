"""assign_clusters 의 클러스터 단위 트랜잭션 격리를 실제 DB 로 확인한다 (Review Focus 4).

_record 는 클러스터마다 커넥션을 열고 커밋하므로 db_conn 픽스처(롤백)로는 볼 수 없다. 테스트 기사만
읽도록 조회를 바꾸고, 만든 행은 끝에 지운다. term_weights 는 vectorize_articles 를 거치지 않고
직접 넣는다 — 그 job 은 test_vectorize_articles_db.py 가 본다.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime

import psycopg
import pytest

import pipelines.news.jobs.assign_clusters as assign_job
from pipelines.common import config
from pipelines.common.config import get_settings
from pipelines.common.failures import FailureRateExceeded
from pipelines.common.timezone import SEOUL_TIMEZONE
from pipelines.news.clustering.document import build_term_weights
from pipelines.news.repositories import news as news_repo

LINKS = ("https://iso/1", "https://iso/2")


def test_assign_commits_other_clusters_when_one_fails(monkeypatch):
    url = get_settings().database_url
    try:
        conn = psycopg.connect(url, connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("로컬 ETL DB가 필요하다: docker compose up -d db")
    at = datetime(2001, 9, 1, 9, tzinfo=SEOUL_TIMEZONE)
    with conn:
        conn.execute("DELETE FROM news WHERE link = ANY(%s)", (list(LINKS),))
        ids = []
        for title, body, link in (
            (
                "엘앤에프, 삼성SDI에 양극재 공급 계약",
                "엘앤에프가 삼성SDI에 양극재를 공급한다. ",
                LINKS[0],
            ),
            ("삼성전자 3분기 실적 발표", "삼성전자가 실적을 발표했다. ", LINKS[1]),
        ):
            news_id = conn.execute(
                "INSERT INTO news (title, body, link, published_at) VALUES (%s, %s, %s, %s) RETURNING id",
                (title, body * 10, link, at),
            ).fetchone()[0]
            news_repo.update_term_weights(conn, news_id, build_term_weights(title, body * 10, []))
            ids.append(news_id)
    conn.close()
    failing, surviving = ids

    @contextmanager
    def real_connection():
        with psycopg.connect(url) as c:
            yield c

    real_assign = news_repo.assign_news

    def assign_or_fail(conn, news_id, cluster_id, score, features):
        if news_id == failing:
            raise RuntimeError("row vanished")
        real_assign(conn, news_id, cluster_id, score, features)

    def only_mine(conn):
        return [r for r in news_repo.select_unclustered(conn) if r["_news_id"] in ids]

    config.get_settings.cache_clear()
    monkeypatch.setattr(assign_job, "connection", real_connection)
    monkeypatch.setattr(assign_job, "select_unclustered", only_mine)
    monkeypatch.setattr(assign_job, "select_seeds", lambda conn, since, first_since: [])
    monkeypatch.setattr(assign_job, "load_idf_tables", lambda conn: {})
    monkeypatch.setattr(assign_job, "assign_news", assign_or_fail)
    try:
        with pytest.raises(FailureRateExceeded):
            assign_job.assign_clusters()

        with psycopg.connect(url) as check:
            rows = dict(
                check.execute(
                    "SELECT id, cluster_id FROM news WHERE id = ANY(%s)", (ids,)
                ).fetchall()
            )
            clusters = check.execute(
                "SELECT count(*) FROM news_clusters WHERE first_published_at = %s", (at,)
            ).fetchone()[0]
        assert rows[failing] is None and rows[surviving] is not None
        assert clusters == 1
    finally:
        config.get_settings.cache_clear()
        with psycopg.connect(url) as cleanup:
            cleanup.execute("DELETE FROM news WHERE link = ANY(%s)", (list(LINKS),))
            cleanup.execute(
                "DELETE FROM news_clusters WHERE first_published_at = %s AND article_count = 1",
                (at,),
            )
