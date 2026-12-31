from __future__ import annotations

from datetime import date

from pipelines.triples.models import Entity, Triplet
from pipelines.triples.repositories.news_triples import insert_triples
from pipelines.triples.rows import triple_row


def _stock(conn, ticker, name):
    return conn.execute(
        "INSERT INTO stocks (name, ticker, exchange) VALUES (%s, %s, 'KOSPI') RETURNING id",
        (name, ticker),
    ).fetchone()[0]


def _promoted_news(conn, link, *stock_ids) -> tuple[int, int]:
    """대표 기사가 승격된 클러스터. (news_id, cluster_id)"""
    news_id = conn.execute(
        "INSERT INTO news (title, body, link, published_at) VALUES ('t', '본문', %s, now()) RETURNING id",
        (link,),
    ).fetchone()[0]
    for stock_id in stock_ids:
        conn.execute(
            "INSERT INTO news_stocks (news_id, stock_id, type) VALUES (%s, %s, 'deal')",
            (news_id, stock_id),
        )
    cluster_id = conn.execute(
        "INSERT INTO news_clusters (representative_id, article_count, first_published_at, mean_published_at, last_published_at)"
        " VALUES (%s, 3, now(), now(), now()) RETURNING id",
        (news_id,),
    ).fetchone()[0]
    conn.execute("UPDATE news SET cluster_id = %s WHERE id = %s", (cluster_id, news_id))
    return news_id, cluster_id


def _triplet(subject: Entity, obj: Entity) -> Triplet:
    return Triplet(
        subject=subject,
        predicate="SUPPLIES_TO",
        object=obj,
        item="양극재",
        source_sentence="s",
        evidence="e",
        tense="past_or_present_fact",
    )


def test_insert_triples_accepts_stock_outside_news_stocks_and_is_idempotent(db_conn):
    a, b, c = (
        _stock(db_conn, f"TT000{i}", n)
        for i, n in ((3, "엘앤에프"), (4, "삼성SDI"), (5, "포스코퓨처엠"))
    )
    news_id, cluster_id = _promoted_news(db_conn, "https://t/2", a, b)
    ok = triple_row(
        _triplet(
            Entity(text="엘앤에프", stock_id=a),
            Entity(text="삼성SDI", stock_id=b),
        )
    )
    body = triple_row(
        _triplet(
            Entity(text="포스코퓨처엠", stock_id=c),
            Entity(text="삼성SDI", stock_id=b),
        )
    )
    assert ok == {
        "subject_stock_id": a,
        "relation": "SUPPLIES_TO",
        "object_stock_id": b,
        "item": "양극재",
        "tense": "past_or_present_fact",
        "evidence": "e",
        "source_sentence": "s",
    }

    assert insert_triples(db_conn, cluster_id, news_id, date(2026, 10, 2), [ok, body]) == 2
    assert insert_triples(db_conn, cluster_id, news_id, date(2026, 10, 2), [ok]) == 0

    row = db_conn.execute(
        "SELECT cluster_id, news_id, mentioned_at, synced_at, source_sentence FROM news_triples"
        " WHERE cluster_id = %s AND subject_stock_id = %s",
        (cluster_id, c),
    ).fetchone()
    assert row == (cluster_id, news_id, date(2026, 10, 2), None, "s")
