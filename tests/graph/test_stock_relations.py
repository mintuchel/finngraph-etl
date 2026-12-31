"""종목 간 관계 간선 — 로컬 Neo4j 가 필요하다(없으면 skip). 트랜잭션은 롤백된다."""

from __future__ import annotations

from datetime import date

import pytest

from pipelines.graph.repositories.stock_nodes import upsert_stocks
from pipelines.graph.repositories.stock_relations import relation_totals, upsert_relations
from tests.graph.helpers import RUN1, STOCK

A, B = 9000001, 9000002
REL = {
    "subject_stock_id": A,
    "relation": "SUPPLIES_TO",
    "object_stock_id": B,
    "mention_count": 2,
    "fact_count": 1,
    "planned_count": 1,
    "possible_count": 0,
    "first_mentioned_at": date(2026, 10, 1),
    "last_mentioned_at": date(2026, 11, 1),
}


def _stocks(tx):
    upsert_stocks(tx, [STOCK, {**STOCK, "stock_id": B, "ticker": "T90002"}], RUN1)


def test_upsert_relations_sets_instead_of_adding(neo4j_tx):
    _stocks(neo4j_tx)
    before = relation_totals(neo4j_tx)
    assert upsert_relations(neo4j_tx, [REL]) == 1
    assert upsert_relations(neo4j_tx, [REL]) == 1
    got = neo4j_tx.run(
        "MATCH (:Stock {stock_id: $a})-[r:SUPPLIES_TO]->(:Stock {stock_id: $b})"
        " RETURN r.mention_count AS n, r.fact_count AS fact, r.planned_count AS planned,"
        " r.possible_count AS possible, r.first_mentioned_at AS first,"
        " r.last_mentioned_at AS last",
        a=A,
        b=B,
    ).data()
    assert len(got) == 1
    assert (got[0]["n"], got[0]["fact"], got[0]["planned"], got[0]["possible"]) == (2, 1, 1, 0)
    assert (got[0]["first"].to_native(), got[0]["last"].to_native()) == (
        date(2026, 10, 1),
        date(2026, 11, 1),
    )
    assert relation_totals(neo4j_tx) == (before[0] + 1, before[1] + 2)


def test_symmetric_relation_is_one_edge_seen_from_both_sides(neo4j_tx):
    _stocks(neo4j_tx)
    upsert_relations(neo4j_tx, [{**REL, "relation": "COMPETES_WITH"}])
    query = "MATCH (:Stock {stock_id: $x})-[r:COMPETES_WITH]-(n:Stock) RETURN n.stock_id AS id"
    assert neo4j_tx.run(query, x=A).value() == [B]
    assert neo4j_tx.run(query, x=B).value() == [A]
    edges = neo4j_tx.run(
        "MATCH (:Stock {stock_id: $a})-[r:COMPETES_WITH]-(:Stock {stock_id: $b})"
        " RETURN count(r) AS n",
        a=A,
        b=B,
    ).single()["n"]
    assert edges == 1


def test_upsert_relations_does_not_count_rows_whose_stock_is_missing(neo4j_tx):
    upsert_stocks(neo4j_tx, [STOCK], RUN1)
    assert upsert_relations(neo4j_tx, [REL]) == 0


def test_upsert_relations_rejects_unregistered_relation_before_writing(neo4j_tx):
    _stocks(neo4j_tx)
    before = relation_totals(neo4j_tx)
    with pytest.raises(ValueError, match="REGULATES"):
        upsert_relations(neo4j_tx, [REL, {**REL, "relation": "REGULATES"}])
    assert relation_totals(neo4j_tx) == before


def test_upsert_relations_rejects_partners_with_which_is_not_projected(neo4j_tx):
    _stocks(neo4j_tx)
    before = relation_totals(neo4j_tx)
    with pytest.raises(ValueError, match="PARTNERS_WITH"):
        upsert_relations(neo4j_tx, [{**REL, "relation": "PARTNERS_WITH"}])
    assert relation_totals(neo4j_tx) == before


def test_relation_totals_count_any_edge_between_stocks(neo4j_tx):
    _stocks(neo4j_tx)
    before = relation_totals(neo4j_tx)
    neo4j_tx.run(
        "MATCH (a:Stock {stock_id: $a}), (b:Stock {stock_id: $b})"
        " CREATE (a)-[:PARTNERS_WITH {mention_count: 3}]->(b)",
        a=A,
        b=B,
    ).consume()
    assert relation_totals(neo4j_tx) == (before[0] + 1, before[1] + 3)
