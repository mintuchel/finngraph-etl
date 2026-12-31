"""INVOLVED_IN 간선 — 로컬 Neo4j 가 필요하다(없으면 skip). 트랜잭션은 롤백된다."""

from __future__ import annotations

from pipelines.graph.repositories.event_nodes import upsert_events
from pipelines.graph.repositories.involved_in import prune_links, upsert_links
from pipelines.graph.repositories.stock_nodes import upsert_stocks
from tests.graph.helpers import EVENT, RUN1, RUN2, STOCK

LINK = {
    "stock_id": 9000001,
    "cluster_id": 9000001,
    "deal_count": 1,
    "risk_count": 0,
    "benefit_count": 2,
}


def _nodes(tx):
    upsert_stocks(tx, [STOCK], RUN1)
    upsert_events(tx, [EVENT], RUN1)


def test_upsert_links_overwrites_counts_and_skips_missing_nodes(neo4j_tx):
    _nodes(neo4j_tx)
    assert upsert_links(neo4j_tx, [LINK, {**LINK, "cluster_id": 9999999}], RUN1) == 1
    assert upsert_links(neo4j_tx, [{**LINK, "deal_count": 5}], RUN2) == 1
    got = neo4j_tx.run(
        "MATCH (:Stock {stock_id: 9000001})-[i:INVOLVED_IN]->(:Event {cluster_id: 9000001})"
        " RETURN i.deal_count AS deal, i.risk_count AS risk, i.benefit_count AS benefit"
    ).data()
    assert got == [{"deal": 5, "risk": 0, "benefit": 2}]


def test_prune_links_removes_edges_not_in_this_run(neo4j_tx):
    _nodes(neo4j_tx)
    upsert_events(neo4j_tx, [{**EVENT, "cluster_id": 9000002}], RUN1)
    upsert_links(neo4j_tx, [LINK, {**LINK, "cluster_id": 9000002}], RUN1)
    upsert_links(neo4j_tx, [LINK], RUN2)
    assert prune_links(neo4j_tx, RUN2) >= 1
    left = neo4j_tx.run(
        "MATCH (:Stock {stock_id: 9000001})-[:INVOLVED_IN]->(e:Event) RETURN e.cluster_id AS id"
    ).value()
    assert left == [9000001]
