"""Triplet → 삼중항 원장 공통 행. 출처(뉴스·리포트·공시)와 무관한 규칙만 둔다.

행은 어느 출처의 원장에나 들어가는 공통 컬럼만 담는다. 출처 키(뉴스의 cluster_id·news_id 등)는
각 출처의 리포지토리가 적재할 때 덧붙인다.
"""

from __future__ import annotations

from pipelines.triples.models import Triplet
from pipelines.triples.ontology.predicate_dict import PREDICATE_DICT, SYMMETRIC_PREDICATES


def triple_row(triplet: Triplet) -> dict | None:
    """Triplet → 원장 공통 행. 미등록 술어면 None.

    대칭 술어(COMPETES_WITH·PARTNERS_WITH)는 stock_id 작은 쪽을 subject 로 둔다 — 그래야 A→B 와
    B→A 가 같은 (subject, relation, object) 키로 접히고, DB 의 ck_*_symmetric_order 도 통과한다.
    """
    if triplet.predicate not in PREDICATE_DICT:
        return None
    subject_id, object_id = triplet.subject.stock_id, triplet.object.stock_id
    if triplet.predicate in SYMMETRIC_PREDICATES and subject_id > object_id:
        subject_id, object_id = object_id, subject_id
    return {
        "subject_stock_id": subject_id,
        "relation": triplet.predicate,
        "object_stock_id": object_id,
        "item": triplet.item,
        "tense": triplet.tense,
        "evidence": triplet.evidence,
        "source_sentence": triplet.source_sentence,
    }
