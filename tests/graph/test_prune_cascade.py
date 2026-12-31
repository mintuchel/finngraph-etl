"""노드를 지울 때 딸린 간선도 함께 사라지는지 — 로컬 Neo4j 가 필요하다(없으면 skip)."""

from __future__ import annotations

from datetime import date

from pipelines.graph.repositories.event_nodes import prune_events, upsert_events
from pipelines.graph.repositories.involved_in import upsert_links
from pipelines.graph.repositories.stock_nodes import prune_stocks, upsert_stocks
from pipelines.graph.repositories.stock_relations import upsert_relations
from tests.graph.helpers import EVENT, RUN1, RUN2, STOCK

A, B = 9000001, 9000002
STOCK_B = {**STOCK, "stock_id": B, "ticker": "T90002"}
EDGES_OF = "MATCH (:Stock {stock_id: $id})-[r]-() RETURN count(r) AS n"


def _link(stock_id: int, cluster_id: int) -> dict:
    return {
        "stock_id": stock_id,
        "cluster_id": cluster_id,
        "deal_count": 1,
        "risk_count": 0,
        "benefit_count": 0,
    }


def test_prune_events_removes_their_involved_in_edges(neo4j_tx):
    upsert_stocks(neo4j_tx, [STOCK], RUN1)
    upsert_events(neo4j_tx, [EVENT, {**EVENT, "cluster_id": 9000002}], RUN1)
    assert upsert_links(neo4j_tx, [_link(A, 9000001), _link(A, 9000002)], RUN1) == 2

    upsert_events(neo4j_tx, [EVENT], RUN2)
    prune_events(neo4j_tx, RUN2)

    assert neo4j_tx.run(EDGES_OF, id=A).single()["n"] == 1
    left = neo4j_tx.run(
        "MATCH (:Stock {stock_id: $id})-[:INVOLVED_IN]->(e:Event) RETURN e.cluster_id AS id", id=A
    ).value()
    assert left == [9000001]


def test_prune_stocks_removes_their_relation_and_event_edges(neo4j_tx):
    upsert_stocks(neo4j_tx, [STOCK, STOCK_B], RUN1)
    upsert_events(neo4j_tx, [EVENT], RUN1)
    relation = {
        "subject_stock_id": A,
        "relation": "SUPPLIES_TO",
        "object_stock_id": B,
        "mention_count": 1,
        "fact_count": 1,
        "planned_count": 0,
        "possible_count": 0,
        "first_mentioned_at": date(2026, 11, 1),
        "last_mentioned_at": date(2026, 11, 1),
    }
    assert upsert_relations(neo4j_tx, [relation]) == 1
    assert upsert_links(neo4j_tx, [_link(A, 9000001), _link(B, 9000001)], RUN1) == 2

    upsert_stocks(neo4j_tx, [STOCK], RUN2)
    prune_stocks(neo4j_tx, RUN2)

    gone = neo4j_tx.run("MATCH (s:Stock {stock_id: $id}) RETURN count(s) AS n", id=B).single()
    assert gone["n"] == 0
    assert neo4j_tx.run(EDGES_OF, id=A).single()["n"] == 1
