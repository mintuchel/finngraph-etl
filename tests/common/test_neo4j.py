from __future__ import annotations


def test_tx_fixture_runs_queries(neo4j_tx):
    assert neo4j_tx.run("RETURN 1 AS n").single()["n"] == 1


def test_tx_fixture_leaves_nothing_behind(neo4j_session):
    tx = neo4j_session.begin_transaction()
    tx.run("CREATE (:Stock {stock_id: 9000099})")
    tx.rollback()
    found = neo4j_session.run("MATCH (s:Stock {stock_id: 9000099}) RETURN count(s) AS n").single()
    assert found["n"] == 0
