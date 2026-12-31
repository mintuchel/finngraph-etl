"""link_stock_relations 를 실제 Postgres·Neo4j 에 대고 끝까지 돌린다 (둘 다 필요, 없으면 skip).

job 이 여는 커넥션·세션을 테스트의 롤백되는 커넥션·트랜잭션으로 바꿔 끼워, 조회 → 집계 → 간선 반영 →
synced_at → 대조가 한 흐름으로 맞물리는지 본다. 테스트가 끝나면 양쪽 모두 아무것도 남지 않는다.

대조는 원장 전체와 그래프 전체를 비교하므로, 로컬 그래프가 로컬 원장과 맞아 있어야 통과한다. 어긋나 있으면
(예: 투영 규칙을 바꾼 직후) graph_sync 를 rebuild=true 로 한 번 돌린 뒤 실행한다.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date

import pytest

from pipelines.graph.jobs import link_stock_relations as job
from pipelines.graph.repositories.stock_nodes import upsert_stocks
from tests.graph.helpers import RUN1, STOCK, make_event, make_stock, make_triple

EDGE = """
MATCH (:Stock {stock_id: $a})-[r:SUPPLIES_TO]->(:Stock {stock_id: $b})
RETURN r.mention_count AS mentions, r.fact_count AS facts, r.planned_count AS planned
"""


class _OpenTx:
    """job 의 graph.begin_transaction() 대역 — 테스트 트랜잭션을 그대로 쓰고 커밋은 하지 않는다."""

    def __init__(self, tx):
        self._tx = tx

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def run(self, *args, **kwargs):
        return self._tx.run(*args, **kwargs)

    def commit(self):
        pass


class _Graph:
    def __init__(self, tx):
        self._tx = tx

    def begin_transaction(self):
        return _OpenTx(self._tx)

    def run(self, *args, **kwargs):
        return self._tx.run(*args, **kwargs)


@pytest.fixture
def stores(monkeypatch, db_conn, neo4j_tx):
    @contextmanager
    def connection():
        yield db_conn

    @contextmanager
    def session():
        yield _Graph(neo4j_tx)

    monkeypatch.setattr(job, "connection", connection)
    monkeypatch.setattr(job, "session", session)
    return db_conn, neo4j_tx


def _synced(conn, triple_id: int) -> bool:
    return conn.execute(
        "SELECT synced_at IS NOT NULL FROM news_triples WHERE id = %s", (triple_id,)
    ).fetchone()[0]


def test_ledger_rows_become_one_edge_whose_counts_follow_the_ledger(stores):
    conn, tx = stores
    a, b, c = (make_stock(conn, t) for t in ("T90031", "T90032", "T90033"))
    upsert_stocks(
        tx,
        [{**STOCK, "stock_id": stock_id, "ticker": f"T{stock_id}"} for stock_id in (a, b, c)],
        RUN1,
    )
    c1, n1 = make_event(conn, "https://g.test/31")
    first = make_triple(
        conn, c1, n1, a, "SUPPLIES_TO", b, tense="future_or_planned", mentioned_at=date(2026, 10, 1)
    )

    job.link_stock_relations()
    assert tx.run(EDGE, a=a, b=b).data() == [{"mentions": 1, "facts": 0, "planned": 1}]
    assert _synced(conn, first)

    c2, n2 = make_event(conn, "https://g.test/32")
    second = make_triple(conn, c2, n2, a, "SUPPLIES_TO", b, mentioned_at=date(2026, 11, 1))
    stats = job.link_stock_relations()
    assert stats["unsynced"] >= 1 and stats["merged"] == stats["keys"]
    assert tx.run(EDGE, a=a, b=b).data() == [{"mentions": 2, "facts": 1, "planned": 1}]
    assert _synced(conn, second)
    assert tx.run(EDGE, a=a, b=c).data() == []

    job.link_stock_relations()
    assert tx.run(EDGE, a=a, b=b).data() == [{"mentions": 2, "facts": 1, "planned": 1}]


def test_deleting_a_synced_ledger_row_is_caught_by_reconciliation(stores):
    conn, tx = stores
    a, b = make_stock(conn, "T90034"), make_stock(conn, "T90035")
    upsert_stocks(
        tx, [{**STOCK, "stock_id": stock_id, "ticker": f"T{stock_id}"} for stock_id in (a, b)], RUN1
    )
    cluster_id, news_id = make_event(conn, "https://g.test/34")
    triple_id = make_triple(conn, cluster_id, news_id, a, "SUPPLIES_TO", b)
    job.link_stock_relations()

    conn.execute("DELETE FROM news_triples WHERE id = %s", (triple_id,))
    with pytest.raises(job.GraphOutOfSync, match="rebuild=true"):
        job.link_stock_relations()


def test_ledger_key_without_a_stock_node_marks_nothing(stores):
    conn, tx = stores
    a, b = make_stock(conn, "T90036"), make_stock(conn, "T90037")
    upsert_stocks(tx, [{**STOCK, "stock_id": a, "ticker": f"T{a}"}], RUN1)
    cluster_id, news_id = make_event(conn, "https://g.test/36")
    triple_id = make_triple(conn, cluster_id, news_id, a, "SUPPLIES_TO", b)

    with pytest.raises(job.GraphOutOfSync):
        job.link_stock_relations()
    assert not _synced(conn, triple_id)


def test_partner_row_is_marked_synced_but_never_becomes_an_edge(stores):
    conn, tx = stores
    a, b = sorted((make_stock(conn, "T90038"), make_stock(conn, "T90039")))
    upsert_stocks(
        tx, [{**STOCK, "stock_id": stock_id, "ticker": f"T{stock_id}"} for stock_id in (a, b)], RUN1
    )
    cluster_id, news_id = make_event(conn, "https://g.test/38")
    partner = make_triple(conn, cluster_id, news_id, a, "PARTNERS_WITH", b)
    supply = make_triple(conn, cluster_id, news_id, a, "SUPPLIES_TO", b)

    stats = job.link_stock_relations()
    assert stats["skipped"] >= 1
    assert _synced(conn, partner) and _synced(conn, supply)
    edges = tx.run(
        "MATCH (:Stock {stock_id: $a})-[r]-(:Stock {stock_id: $b}) RETURN type(r) AS relation",
        a=a,
        b=b,
    ).value()
    assert edges == ["SUPPLIES_TO"]
