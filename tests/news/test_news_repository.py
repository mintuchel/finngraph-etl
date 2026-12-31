"""뉴스 저장소 DB 테스트. 2001년 날짜를 써서 실데이터와 섞이지 않게 한다."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from pipelines.common.timezone import SEOUL_TIMEZONE
from pipelines.news.clustering.document import build_term_weights
from pipelines.news.repositories import news as news_repo
from pipelines.news.repositories import news_clusters as clusters_repo
from pipelines.news.repositories.news_stocks import linked_stocks

T0 = datetime(2001, 9, 1, 9, tzinfo=SEOUL_TIMEZONE)


def _stock(conn, ticker: str, name: str) -> int:
    return conn.execute(
        "INSERT INTO stocks (name, ticker, exchange) VALUES (%s, %s, 'KOSPI') RETURNING id",
        (name, ticker),
    ).fetchone()[0]


def _item(link: str, stock_id: int, title: str = "엘앤에프, 삼성SDI에 양극재 공급") -> dict:
    return {
        "title": title,
        "link": link,
        "originallink": link,
        "pubDate": "Sat, 01 Sep 2001 10:00:00 +0900",
        "_text": "엘앤에프가 삼성SDI에 양극재를 공급한다. " * 10,
        "_query_stock": {"stock_id": stock_id, "name": "엘앤에프"},
        "_linked_stocks": [{"stock_id": stock_id, "name": "엘앤에프", "type": "deal"}],
    }


def test_save_news_rejects_articles_without_a_usable_pub_date(db_conn):
    a = _stock(db_conn, "TN0002", "엘앤에프")
    missing = {**_item("https://n/nodate", a), "pubDate": ""}
    absent = {k: v for k, v in _item("https://n/absent", a).items() if k != "pubDate"}
    broken = {**_item("https://n/broken", a), "pubDate": "어제 오후 3시"}

    counts = news_repo.save_news(db_conn, [missing, absent, broken])

    assert (counts["inserted_count"], counts["failed_count"]) == (0, 3)
    stored = db_conn.execute(
        "SELECT count(*) FROM news WHERE link IN ('https://n/nodate','https://n/absent','https://n/broken')"
    ).fetchone()[0]
    assert stored == 0


def test_save_news_stores_pub_date_as_the_same_instant_with_offset(db_conn):
    a = _stock(db_conn, "TN0003", "엘앤에프")
    item = _item("https://n/instant", a)

    news_repo.save_news(db_conn, [item])

    stored = db_conn.execute(
        "SELECT published_at FROM news WHERE id = %s", (item["_news_id"],)
    ).fetchone()[0]
    assert stored == datetime(2001, 9, 1, 10, tzinfo=SEOUL_TIMEZONE)


def test_save_news_links_stocks_in_the_same_savepoint_and_skips_existing(db_conn):
    a = _stock(db_conn, "TN0001", "엘앤에프")
    items = [_item("https://n/1", a), _item("https://n/1", a), _item("https://n/2", 999999)]

    counts = news_repo.save_news(db_conn, items)

    assert (counts["inserted_count"], counts["skipped_existing_count"], counts["failed_count"]) == (
        1,
        1,
        1,
    )
    assert counts["linked_count"] == 1
    assert items[1]["_news_id"] == items[0]["_news_id"]
    assert (
        db_conn.execute("SELECT count(*) FROM news WHERE link = 'https://n/2'").fetchone()[0] == 0
    )
    stored = db_conn.execute(
        "SELECT body, original_link FROM news WHERE id = %s", (items[0]["_news_id"],)
    ).fetchone()
    assert stored[0].startswith("엘앤에프가") and stored[1] == "https://n/1"


def test_save_news_keeps_articles_that_differ_only_in_query(db_conn):
    a = _stock(db_conn, "TN0004", "엘앤에프")
    items = [
        _item("https://n/view.php?idxno=1", a),
        _item("https://n/view.php?idxno=2", a),
    ]

    counts = news_repo.save_news(db_conn, items)

    assert (counts["inserted_count"], counts["skipped_existing_count"]) == (2, 0)


def test_vectorize_unclustered_and_assignment_roundtrip(db_conn):
    a = _stock(db_conn, "TN0003", "엘앤에프")
    items = [_item("https://n/u1", a), _item("https://n/u2", a)]
    news_repo.save_news(db_conn, items)
    ids = {item["_news_id"] for item in items}

    assert {r["_news_id"] for r in news_repo.select_unclustered(db_conn)} & ids == set()
    pending = [r for r in news_repo.select_unvectorized(db_conn) if r["_news_id"] in ids]
    assert [set(r) for r in pending] == [{"_news_id", "title", "body", "stock_ids"}] * 2
    assert pending[0]["stock_ids"] == [a] and pending[0]["body"].startswith("엘앤에프가")

    for row in pending:
        news_repo.update_term_weights(
            db_conn,
            row["_news_id"],
            build_term_weights(row["title"], row["body"], row["stock_ids"]),
        )

    assert not [r for r in news_repo.select_unvectorized(db_conn) if r["_news_id"] in ids]
    rows = [r for r in news_repo.select_unclustered(db_conn) if r["_news_id"] in ids]
    assert [set(r) for r in rows] == [{"_news_id", "title", "term_weights", "published_at"}] * 2
    assert rows[0]["published_at"].tzinfo is not None
    assert set(rows[0]["term_weights"]) == {"title", "body", "entities"}
    assert rows[0]["term_weights"]["entities"] == {str(a): 1.0}

    cluster_id = clusters_repo.insert_cluster(
        db_conn,
        centroids={"title": {"양극재": 1.0}, "body": {}, "entities": {str(a): 1.0}},
        article_count=1,
        keywords=["양극재"],
        first_published_at=T0,
        mean_published_at=T0,
        last_published_at=T0,
    )
    features = {
        "title": 0.9,
        "body": 0.5,
        "all": 0.7,
        "entities": 1.0,
        "last": 1.0,
        "mean": 0.99,
        "first": 0.98,
    }
    news_repo.assign_news(db_conn, rows[0]["_news_id"], cluster_id, None, None)
    news_repo.assign_news(db_conn, rows[1]["_news_id"], cluster_id, 3.87, features)

    assert {r["_news_id"] for r in news_repo.select_unclustered(db_conn)} & ids == set()
    members = news_repo.select_cluster_members(db_conn, [cluster_id])[cluster_id]
    assert [m["_news_id"] for m in members] == sorted(ids)
    assert set(members[0]) == {"_news_id", "title", "term_weights", "body_length", "published_at"}
    assert members[0]["body_length"] > 0 and "양극재" in members[0]["term_weights"]["body"]
    headlines = news_repo.select_cluster_headlines(db_conn, [cluster_id], 1)[cluster_id]
    assert headlines == [(members[0]["title"], members[0]["published_at"])]
    sim, stored_features = db_conn.execute(
        "SELECT cluster_score, cluster_features FROM news WHERE id = %s",
        (rows[1]["_news_id"],),
    ).fetchone()
    assert float(sim) == 3.87 and stored_features == features
    first_sim, first_features = db_conn.execute(
        "SELECT cluster_score, cluster_features FROM news WHERE id = %s",
        (rows[0]["_news_id"],),
    ).fetchone()
    assert first_sim is None and first_features is None


def test_cluster_update_seed_and_promotion(db_conn):
    a = _stock(db_conn, "TN0004", "엘앤에프")
    items = [_item("https://n/p1", a), _item("https://n/p2", a), _item("https://n/p3", a)]
    news_repo.save_news(db_conn, items)
    for item in items:
        news_repo.update_term_weights(
            db_conn, item["_news_id"], build_term_weights(item["title"], item["_text"], [a])
        )
    cluster_id = clusters_repo.insert_cluster(
        db_conn,
        centroids={"title": {"a": 1.0}, "body": {}, "entities": {}},
        article_count=1,
        keywords=["a"],
        first_published_at=T0,
        mean_published_at=T0,
        last_published_at=T0,
    )
    clusters_repo.update_cluster(
        db_conn,
        cluster_id,
        centroids={"title": {"a": 3.0}, "body": {"b": 1.0}, "entities": {}},
        article_count=3,
        keywords=["a"],
        first_published_at=T0 - timedelta(hours=1),
        mean_published_at=T0 + timedelta(hours=1),
        last_published_at=T0 + timedelta(hours=2),
    )
    clusters_repo.update_cluster(
        db_conn,
        cluster_id,
        centroids={"title": {"a": 3.0}, "body": {"b": 1.0}, "entities": {}},
        article_count=3,
        keywords=["a"],
        first_published_at=T0 + timedelta(days=1),
        mean_published_at=T0 + timedelta(hours=1),
        last_published_at=T0,
    )
    for item in items:
        news_repo.assign_news(db_conn, item["_news_id"], cluster_id, 2.5, None)

    [seed] = [
        s
        for s in clusters_repo.select_seeds(db_conn, T0 - timedelta(days=1), T0 - timedelta(days=1))
        if s.cluster_id == cluster_id
    ]
    assert seed.centroids == {"title": {"a": 3.0}, "body": {"b": 1.0}, "entities": {}}
    assert seed.documents == [
        news_repo.select_cluster_members(db_conn, [cluster_id])[cluster_id][i]["term_weights"]
        for i in range(3)
    ]
    assert len(seed.documents) == 3 and "양극재" in seed.documents[0]["body"]
    assert (seed.article_count, seed.first_published_at, seed.mean_published_at) == (
        3,
        T0 - timedelta(hours=1),
        T0 + timedelta(hours=1),
    )
    assert seed.last_published_at == T0 + timedelta(hours=2)
    assert not [
        s
        for s in clusters_repo.select_seeds(db_conn, T0 + timedelta(days=1), T0 - timedelta(days=1))
        if s.cluster_id == cluster_id
    ]
    assert not [
        s
        for s in clusters_repo.select_seeds(db_conn, T0 - timedelta(days=1), T0)
        if s.cluster_id == cluster_id
    ]

    since = datetime.now(SEOUL_TIMEZONE) - timedelta(days=1)
    assert cluster_id in clusters_repo.select_promotable(db_conn, 3, since)
    assert cluster_id not in clusters_repo.select_promotable(db_conn, 4, since)
    assert clusters_repo.set_representative(db_conn, cluster_id, 999999) is False
    assert clusters_repo.set_representative(db_conn, cluster_id, items[0]["_news_id"]) is True
    assert clusters_repo.set_representative(db_conn, cluster_id, items[1]["_news_id"]) is False
    assert cluster_id in clusters_repo.select_untitled(db_conn, 3)
    clusters_repo.update_title(db_conn, cluster_id, "양극재 공급 계약")
    assert cluster_id not in clusters_repo.select_untitled(db_conn, 3)
    assert clusters_repo.count_pending_triples(db_conn, 3) >= 1
    unsummarized = [
        r
        for r in news_repo.select_unsummarized(db_conn, 3)
        if r["_news_id"] == items[0]["_news_id"]
    ]
    assert unsummarized and unsummarized[0]["_text"]
    news_repo.update_summary(
        db_conn, items[0]["_news_id"], "요약이에요.", [{"kind": "CHANGE", "text": "바뀌어요."}]
    )
    assert not [
        r
        for r in news_repo.select_unsummarized(db_conn, 3)
        if r["_news_id"] == items[0]["_news_id"]
    ]
    stored = db_conn.execute(
        "SELECT summary FROM news WHERE id = %s", (items[0]["_news_id"],)
    ).fetchone()[0]
    assert stored == {"summary": "요약이에요.", "points": [{"kind": "CHANGE", "text": "바뀌어요."}]}


def test_select_names_by_id_reads_search_names_for_any_market(db_conn):
    from pipelines.stocks.repositories.stocks import select_names_by_id

    a = _stock(db_conn, "TN0005", "엘앤에프(우)")
    b = _stock(db_conn, "TN0006", "에코프로")

    assert select_names_by_id(db_conn, [a, b, -1]) == {a: "엘앤에프(우)", b: "에코프로"}
    assert select_names_by_id(db_conn, []) == {}


def test_linked_stocks_pairs_each_stock_with_its_type():
    item = {
        "_linked_stocks": [
            {"stock_id": 3, "type": "deal"},
            {"stock_id": 3, "type": "risk"},
            {"stock_id": 4, "type": "benefit"},
        ]
    }
    assert linked_stocks(item) == [(3, "deal"), (4, "benefit")]
    assert linked_stocks({"_linked_stocks": []}) == []
    assert linked_stocks({"_query_stock": {"stock_id": 7}}) == []


@pytest.mark.parametrize("link_type", [None, "", "has_deal", "party"])
def test_linked_stocks_rejects_a_missing_or_unknown_type(link_type):
    with pytest.raises(ValueError, match="연결 유형이 없다"):
        linked_stocks({"_linked_stocks": [{"stock_id": 3, "type": link_type}]})
