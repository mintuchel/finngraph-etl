"""스키마가 지원해야 하는 조회 여섯 개 (설계 §6) — 로컬 Neo4j 가 필요하다(없으면 skip).

조회 문장은 이 파일의 상수로만 둔다. 템플릿·도구 구현은 다음 프로젝트이고, 여기서는 지금 스키마와
동기화 코드가 그 조회를 감당하는지만 확인한다. 실패하면 조회를 비틀지 말고 스키마·upsert 를 본다.
"""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from pipelines.graph.repositories.event_nodes import upsert_events
from pipelines.graph.repositories.involved_in import upsert_links
from pipelines.graph.repositories.stock_nodes import upsert_stocks
from pipelines.graph.repositories.stock_relations import upsert_relations
from tests.graph.helpers import RUN1, STOCK

S = 9000001
SINCE = datetime(2026, 11, 1, tzinfo=UTC)
BENEFIT_RELATIONS = ["SUPPLIES_TO", "OWNS_STAKE_IN", "ACQUIRES", "COMPETES_WITH"]

RELATED = """
MATCH (s:Stock {stock_id: $id})-[r]-(n:Stock)
WHERE type(r) IN $relations
RETURN n.stock_id AS id, type(r) AS relation, startNode(r) = s AS outgoing,
       r.mention_count AS mention_count, r.fact_count AS fact_count,
       r.last_mentioned_at AS last_mentioned_at
ORDER BY r.last_mentioned_at DESC, id
LIMIT $limit
"""
STOCK_EVENTS = """
MATCH (:Stock {stock_id: $id})-[i:INVOLVED_IN]->(e:Event)
WHERE e.last_published_at >= $since
RETURN e.cluster_id AS cluster_id, e.title AS title, e.last_published_at AS last_published_at,
       i.deal_count AS deal_count, i.risk_count AS risk_count, i.benefit_count AS benefit_count
ORDER BY e.last_published_at DESC
LIMIT $limit
"""
SHARED_EVENTS = """
MATCH (:Stock {stock_id: $a})-[:INVOLVED_IN]->(e:Event)<-[:INVOLVED_IN]-(:Stock {stock_id: $b})
RETURN e.cluster_id AS cluster_id
"""
NEIGHBOR_EVENTS = """
MATCH (:Stock {stock_id: $id})-[r]-(n:Stock)-[:INVOLVED_IN]->(e:Event)
WHERE type(r) IN $relations AND e.last_published_at >= $since
RETURN n.stock_id AS neighbor_id, type(r) AS relation, e.cluster_id AS cluster_id,
       e.last_published_at AS last_published_at
ORDER BY e.last_published_at DESC
LIMIT $limit
"""
SUPPLY_UPSTREAM = """
MATCH (:Stock {stock_id: $id})<-[:SUPPLIES_TO*1..2]-(n:Stock)
RETURN DISTINCT n.stock_id AS id
"""
CO_MENTIONED = """
MATCH (:Stock {stock_id: $id})-[:INVOLVED_IN]->(e:Event)<-[:INVOLVED_IN]-(n:Stock)
WHERE e.last_published_at >= $since
RETURN n.stock_id AS id, count(e) AS shared_events
ORDER BY shared_events DESC, id
LIMIT $limit
"""


def _relation(subject: int, relation: str, obj: int) -> dict:
    return {
        "subject_stock_id": subject,
        "relation": relation,
        "object_stock_id": obj,
        "mention_count": 1,
        "fact_count": 1,
        "planned_count": 0,
        "possible_count": 0,
        "first_mentioned_at": date(2026, 11, 1),
        "last_mentioned_at": date(2026, 11, 1),
    }


def _event(cluster_id: int, at: datetime) -> dict:
    return {
        "cluster_id": cluster_id,
        "title": f"사건 {cluster_id}",
        "first_published_at": at,
        "last_published_at": at,
        "article_count": 3,
    }


def _link(stock_id: int, cluster_id: int, **counts: int) -> dict:
    return {
        "stock_id": stock_id,
        "cluster_id": cluster_id,
        "deal_count": 0,
        "risk_count": 0,
        "benefit_count": 0,
        **counts,
    }


@pytest.fixture
def graph(neo4j_tx):
    """공급: 9000003 → 9000002 → S → 9000004.  경쟁: S ~ 9000005.  지분: 9000006 → S.
    사건: E1(11-10) ← S·9000004,  E2(11-12) ← 9000002,  E3(08-01) ← S·9000004."""
    stocks = [
        {**STOCK, "stock_id": 9000000 + i, "ticker": f"T9000{i}", "name": f"종목{i}"}
        for i in range(1, 7)
    ]
    upsert_stocks(neo4j_tx, stocks, RUN1)
    merged = upsert_relations(
        neo4j_tx,
        [
            _relation(9000002, "SUPPLIES_TO", S),
            _relation(9000003, "SUPPLIES_TO", 9000002),
            _relation(S, "SUPPLIES_TO", 9000004),
            _relation(S, "COMPETES_WITH", 9000005),
            _relation(9000006, "OWNS_STAKE_IN", S),
        ],
    )
    assert merged == 5
    upsert_events(
        neo4j_tx,
        [
            _event(9000001, datetime(2026, 11, 10, tzinfo=UTC)),
            _event(9000002, datetime(2026, 11, 12, tzinfo=UTC)),
            _event(9000003, datetime(2026, 8, 1, tzinfo=UTC)),
        ],
        RUN1,
    )
    linked = upsert_links(
        neo4j_tx,
        [
            _link(S, 9000001, deal_count=2),
            _link(9000004, 9000001, deal_count=1),
            _link(9000002, 9000002, risk_count=3),
            _link(S, 9000003, benefit_count=1),
            _link(9000004, 9000003, benefit_count=1),
        ],
        RUN1,
    )
    assert linked == 5
    return neo4j_tx


def test_related_companies_follow_only_requested_relations(graph):
    everyone = {r["id"] for r in graph.run(RELATED, id=S, relations=BENEFIT_RELATIONS, limit=10)}
    assert everyone == {9000002, 9000004, 9000005, 9000006}
    supply_and_rivals = ["SUPPLIES_TO", "COMPETES_WITH"]
    ids = {r["id"] for r in graph.run(RELATED, id=S, relations=supply_and_rivals, limit=10)}
    assert ids == {9000002, 9000004, 9000005}


def test_related_companies_report_direction(graph):
    rows = graph.run(RELATED, id=S, relations=["SUPPLIES_TO"], limit=10)
    assert {r["id"]: r["outgoing"] for r in rows} == {9000002: False, 9000004: True}


def test_stock_events_filter_by_time_and_type(graph):
    recent = [r["cluster_id"] for r in graph.run(STOCK_EVENTS, id=S, since=SINCE, limit=10)]
    assert recent == [9000001]
    risky = [
        r["cluster_id"]
        for r in graph.run(STOCK_EVENTS, id=9000002, since=SINCE, limit=10)
        if r["risk_count"] > 0
    ]
    assert risky == [9000002]


def test_events_shared_by_two_stocks(graph):
    shared = {r["cluster_id"] for r in graph.run(SHARED_EVENTS, a=S, b=9000004)}
    assert shared == {9000001, 9000003}


def test_recent_events_of_neighbors(graph):
    rows = graph.run(NEIGHBOR_EVENTS, id=S, relations=["SUPPLIES_TO"], since=SINCE, limit=10)
    assert {(r["neighbor_id"], r["cluster_id"]) for r in rows} == {
        (9000002, 9000002),
        (9000004, 9000001),
    }


def test_supply_chain_two_hops_upstream(graph):
    assert {r["id"] for r in graph.run(SUPPLY_UPSTREAM, id=S)} == {9000002, 9000003}


def test_co_mentioned_stocks_ranked_by_shared_events(graph):
    since_spring = datetime(2026, 5, 1, tzinfo=UTC)
    rows = graph.run(CO_MENTIONED, id=S, since=since_spring, limit=10)
    assert [(r["id"], r["shared_events"]) for r in rows] == [(9000004, 2)]
