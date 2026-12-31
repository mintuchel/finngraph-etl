"""종목 간 관계 간선 (Stock → Stock) — 원장(news_triples)의 (주체, 술어, 객체)마다 간선 하나.

간선 타입은 원장의 relation 값 그대로다. 속성은 원장 전체를 집계한 값으로 덮어쓴다(SET) — 더하지
않는다. 대칭 술어(COMPETES_WITH)도 원장의 순서(작은 stock_id → 큰 stock_id)대로 한 방향만 저장하고,
읽는 쪽이 방향 없이 조회한다. 근거 문장·품목·사건별 시제는 넣지 않는다.

제휴(PARTNERS_WITH)는 그래프에 올리지 않는다(UNPROJECTED_RELATIONS). 방향도 크기도 없어 수혜·리스크
탐색에 쓰이지 않고, MOU 는 구속력이 없어 "지금 유효한 관계"로 쌓기 어렵다. 추출과 원장에는 남긴다 —
공급이 아닌 협력 기사를 받아 주는 분류라서, 없애면 MOU 가 SUPPLIES_TO 로 샌다. 제휴한 두 종목은
같은 Event 에 INVOLVED_IN 으로 붙으므로 "함께 언급된 종목"으로는 계속 찾을 수 있다.

함수는 tx 를 받고 커밋하지 않는다.
"""

from __future__ import annotations

from pipelines.triples.ontology.predicate_dict import REGISTERED_PREDICATES

UNPROJECTED_RELATIONS: frozenset[str] = frozenset({"PARTNERS_WITH"})
RELATION_TYPES: tuple[str, ...] = tuple(sorted(REGISTERED_PREDICATES - UNPROJECTED_RELATIONS))

_UPSERT_TEMPLATE = """
UNWIND $rows AS row
MATCH (a:Stock {{stock_id: row.subject_stock_id}}), (b:Stock {{stock_id: row.object_stock_id}})
MERGE (a)-[r:{relation}]->(b)
SET r.mention_count = row.mention_count,
    r.fact_count = row.fact_count,
    r.planned_count = row.planned_count,
    r.possible_count = row.possible_count,
    r.first_mentioned_at = row.first_mentioned_at,
    r.last_mentioned_at = row.last_mentioned_at
RETURN count(r) AS n
"""
UPSERT_RELATIONS_CYPHER: dict[str, str] = {
    relation: _UPSERT_TEMPLATE.format(relation=relation) for relation in RELATION_TYPES
}

RELATION_TOTALS_CYPHER = """
MATCH (:Stock)-[r]->(:Stock)
RETURN count(r) AS edges, coalesce(sum(r.mention_count), 0) AS mentions
"""


def upsert_relations(tx, rows: list[dict]) -> int:
    """반영된 간선 수의 합. 종목 노드가 없는 행은 빠지므로 len(rows) 보다 작을 수 있다.

    투영 대상이 아닌 술어(등록되지 않았거나 UNPROJECTED_RELATIONS)가 하나라도 있으면 아무것도 쓰기
    전에 ValueError 다.
    """
    by_relation: dict[str, list[dict]] = {}
    for row in rows:
        by_relation.setdefault(row["relation"], []).append(row)
    unknown = sorted(set(by_relation) - set(RELATION_TYPES))
    if unknown:
        raise ValueError(f"그래프에 올리지 않는 술어: {', '.join(unknown)}")

    merged = 0
    for relation, group in by_relation.items():
        merged += tx.run(UPSERT_RELATIONS_CYPHER[relation], rows=group).single()["n"]
    return merged


def relation_totals(tx) -> tuple[int, int]:
    """종목 사이 간선 전체의 (간선 수, mention_count 합). 원장의 synced_totals 와 같아야 한다."""
    record = tx.run(RELATION_TOTALS_CYPHER).single()
    return record["edges"], record["mentions"]
