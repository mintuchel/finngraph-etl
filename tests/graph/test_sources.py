"""그래프 동기화가 Postgres 에서 읽는 조회 — 로컬 ETL DB 가 필요하다(없으면 skip)."""

from __future__ import annotations

from datetime import date

from pipelines.news.repositories.news_clusters import select_graph_events
from pipelines.news.repositories.news_stocks import select_event_stock_links
from pipelines.stocks.repositories.stocks import select_graph_stocks
from pipelines.triples.repositories.news_triples import (
    aggregate_relations,
    mark_synced,
    reset_synced,
    select_unsynced,
    synced_totals,
)
from tests.graph.helpers import add_article, make_event, make_stock, make_triple

PROJECTED = ["ACQUIRES", "COMPETES_WITH", "OWNS_STAKE_IN", "SUPPLIES_TO"]


def test_select_graph_stocks_returns_node_properties(db_conn):
    stock_id = make_stock(db_conn, "T90001", "테스트A")
    [row] = [r for r in select_graph_stocks(db_conn) if r["stock_id"] == stock_id]
    assert row == {
        "stock_id": stock_id,
        "ticker": "T90001",
        "name": "테스트A",
        "exchange": "KOSPI",
        "is_krx100": False,
        "is_krx300": False,
        "is_kosdaq150": False,
    }


def test_select_graph_events_only_promoted_and_titled(db_conn):
    titled, _ = make_event(db_conn, "https://g.test/1", title="사건")
    untitled, _ = make_event(db_conn, "https://g.test/2", title=None)
    rows = {r["cluster_id"]: r for r in select_graph_events(db_conn)}
    assert titled in rows and untitled not in rows
    assert set(rows[titled]) == {
        "cluster_id",
        "title",
        "first_published_at",
        "last_published_at",
        "article_count",
    }
    assert rows[titled]["title"] == "사건" and rows[titled]["article_count"] == 3


def test_reset_synced_clears_every_row(db_conn):
    a, b = make_stock(db_conn, "T90002"), make_stock(db_conn, "T90003")
    cluster_id, news_id = make_event(db_conn, "https://g.test/3")
    triple_id = make_triple(db_conn, cluster_id, news_id, a, "SUPPLIES_TO", b)
    db_conn.execute("UPDATE news_triples SET synced_at = now() WHERE id = %s", (triple_id,))
    assert reset_synced(db_conn) >= 1
    synced = db_conn.execute(
        "SELECT count(*) FROM news_triples WHERE synced_at IS NOT NULL"
    ).fetchone()[0]
    assert synced == 0


def test_event_stock_links_count_articles_by_type_and_add_triple_parties(db_conn):
    a, b, c = (make_stock(db_conn, t) for t in ("T90011", "T90012", "T90013"))
    cluster_id, rep = make_event(db_conn, "https://g.test/11", links={a: "deal"})
    add_article(db_conn, cluster_id, "https://g.test/12", links={a: "benefit", b: "risk"})
    make_triple(db_conn, cluster_id, rep, c, "SUPPLIES_TO", a)
    rows = {
        r["stock_id"]: r for r in select_event_stock_links(db_conn) if r["cluster_id"] == cluster_id
    }
    assert rows[a] == {
        "cluster_id": cluster_id,
        "stock_id": a,
        "deal_count": 1,
        "risk_count": 0,
        "benefit_count": 1,
    }
    assert (rows[b]["deal_count"], rows[b]["risk_count"], rows[b]["benefit_count"]) == (0, 1, 0)
    assert (rows[c]["deal_count"], rows[c]["risk_count"], rows[c]["benefit_count"]) == (0, 0, 0)
    assert set(rows) == {a, b, c}


def test_event_stock_links_skip_clusters_that_are_not_events(db_conn):
    a = make_stock(db_conn, "T90014")
    untitled, _ = make_event(db_conn, "https://g.test/13", title=None, links={a: "risk"})
    assert not [r for r in select_event_stock_links(db_conn) if r["cluster_id"] == untitled]


def test_aggregate_relations_counts_by_tense_over_the_whole_ledger(db_conn):
    a, b = make_stock(db_conn, "T90021"), make_stock(db_conn, "T90022")
    c1, n1 = make_event(db_conn, "https://g.test/21")
    c2, n2 = make_event(db_conn, "https://g.test/22")
    t1 = make_triple(
        db_conn,
        c1,
        n1,
        a,
        "SUPPLIES_TO",
        b,
        tense="future_or_planned",
        mentioned_at=date(2026, 10, 1),
    )
    t2 = make_triple(
        db_conn,
        c2,
        n2,
        a,
        "SUPPLIES_TO",
        b,
        tense="past_or_present_fact",
        mentioned_at=date(2026, 11, 1),
    )
    assert mark_synced(db_conn, [t1]) == 1

    assert [r for r in select_unsynced(db_conn) if r["subject_stock_id"] == a] == [
        {"id": t2, "subject_stock_id": a, "relation": "SUPPLIES_TO", "object_stock_id": b}
    ]
    assert aggregate_relations(db_conn, [(a, "SUPPLIES_TO", b)], [t2]) == [
        {
            "subject_stock_id": a,
            "relation": "SUPPLIES_TO",
            "object_stock_id": b,
            "mention_count": 2,
            "fact_count": 1,
            "planned_count": 1,
            "possible_count": 0,
            "first_mentioned_at": date(2026, 10, 1),
            "last_mentioned_at": date(2026, 11, 1),
        }
    ]
    assert aggregate_relations(db_conn, [], []) == []


def test_aggregate_relations_ignores_rows_that_arrived_after_the_read(db_conn):
    a, b = make_stock(db_conn, "T90026"), make_stock(db_conn, "T90027")
    c1, n1 = make_event(db_conn, "https://g.test/26")
    c2, n2 = make_event(db_conn, "https://g.test/27")
    read = make_triple(db_conn, c1, n1, a, "SUPPLIES_TO", b)
    make_triple(db_conn, c2, n2, a, "SUPPLIES_TO", b)
    [row] = aggregate_relations(db_conn, [(a, "SUPPLIES_TO", b)], [read])
    assert row["mention_count"] == 1


def test_mark_synced_touches_only_given_ids(db_conn):
    a, b, c = (make_stock(db_conn, t) for t in ("T90023", "T90024", "T90025"))
    cluster_id, news_id = make_event(db_conn, "https://g.test/23")
    read = make_triple(db_conn, cluster_id, news_id, a, "SUPPLIES_TO", b)
    arrived_later = make_triple(db_conn, cluster_id, news_id, a, "SUPPLIES_TO", c)
    before = synced_totals(db_conn, PROJECTED)
    assert mark_synced(db_conn, [read]) == 1
    still_unsynced = db_conn.execute(
        "SELECT synced_at IS NULL FROM news_triples WHERE id = %s", (arrived_later,)
    ).fetchone()[0]
    assert still_unsynced
    assert synced_totals(db_conn, PROJECTED) == (before[0] + 1, before[1] + 1)


def test_synced_totals_count_only_the_given_relations(db_conn):
    a, b = sorted((make_stock(db_conn, "T90028"), make_stock(db_conn, "T90029")))
    cluster_id, news_id = make_event(db_conn, "https://g.test/28")
    partner = make_triple(db_conn, cluster_id, news_id, a, "PARTNERS_WITH", b)
    before = synced_totals(db_conn, PROJECTED)
    assert mark_synced(db_conn, [partner]) == 1
    assert synced_totals(db_conn, PROJECTED) == before
