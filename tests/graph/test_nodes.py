"""Stock·Event 노드와 스키마 — 로컬 Neo4j 가 필요하다(없으면 skip). 트랜잭션은 롤백된다."""

from __future__ import annotations

from pipelines.graph.repositories.event_nodes import prune_events, upsert_events
from pipelines.graph.repositories.stock_nodes import prune_stocks, upsert_stocks
from pipelines.graph.schema import ensure_schema, wipe
from tests.graph.helpers import EVENT, RUN1, RUN2, SEOUL_9AM, STOCK


def test_ensure_schema_is_repeatable(neo4j_session):
    ensure_schema(neo4j_session)
    ensure_schema(neo4j_session)
    names = {r["name"] for r in neo4j_session.run("SHOW CONSTRAINTS YIELD name")}
    names |= {r["name"] for r in neo4j_session.run("SHOW INDEXES YIELD name")}
    assert {"stock_id_unique", "event_cluster_id_unique", "event_last_published_at"} <= names


def test_upsert_stocks_is_idempotent_and_overwrites(neo4j_tx):
    assert upsert_stocks(neo4j_tx, [STOCK], RUN1) == 1
    assert upsert_stocks(neo4j_tx, [{**STOCK, "name": "새이름"}], RUN2) == 1
    got = neo4j_tx.run(
        "MATCH (s:Stock {stock_id: 9000001}) RETURN s.name AS name, s.ticker AS ticker,"
        " s.is_krx100 AS krx100"
    ).data()
    assert got == [{"name": "새이름", "ticker": "T90001", "krx100": True}]


def test_prune_stocks_removes_nodes_not_in_this_run(neo4j_tx):
    upsert_stocks(neo4j_tx, [STOCK, {**STOCK, "stock_id": 9000002, "ticker": "T90002"}], RUN1)
    upsert_stocks(neo4j_tx, [STOCK], RUN2)
    assert prune_stocks(neo4j_tx, RUN2) >= 1
    left = neo4j_tx.run(
        "MATCH (s:Stock) WHERE s.stock_id IN [9000001, 9000002] RETURN s.stock_id AS id"
    ).value()
    assert left == [9000001]


def test_event_time_is_stored_as_an_instant(neo4j_tx):
    upsert_events(neo4j_tx, [EVENT], RUN1)
    got = neo4j_tx.run(
        "MATCH (e:Event {cluster_id: 9000001}) RETURN e.last_published_at AS at,"
        " e.last_published_at >= datetime('2026-11-10T00:00:00Z') AS on_the_day,"
        " e.last_published_at < datetime('2026-11-10T00:00:01Z') AS just_after_midnight_utc"
    ).single()
    assert got["at"].to_native() == SEOUL_9AM
    assert got["on_the_day"] and got["just_after_midnight_utc"]


def test_prune_events_removes_nodes_not_in_this_run(neo4j_tx):
    upsert_events(neo4j_tx, [EVENT, {**EVENT, "cluster_id": 9000002}], RUN1)
    upsert_events(neo4j_tx, [EVENT], RUN2)
    assert prune_events(neo4j_tx, RUN2) >= 1
    left = neo4j_tx.run(
        "MATCH (e:Event) WHERE e.cluster_id IN [9000001, 9000002] RETURN e.cluster_id AS id"
    ).value()
    assert left == [9000001]


def test_wipe_removes_everything(neo4j_tx):
    upsert_stocks(neo4j_tx, [STOCK], RUN1)
    wipe(neo4j_tx)
    assert neo4j_tx.run("MATCH (n) RETURN count(n) AS n").single()["n"] == 0
