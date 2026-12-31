from __future__ import annotations

from pipelines.triples.models import Entity, EvaluatedTriple, Triplet
from pipelines.triples.nodes.triplet_builder import TripletBuilder
from pipelines.triples.rows import triple_row
from pipelines.triples.workflow import triplet_rows


def _entity(name: str, stock_id: int) -> Entity:
    return Entity(text=name, stock_id=stock_id)


def _triplet(
    predicate: str = "SUPPLIES_TO",
    item: str | None = None,
    subject_id: int = 1,
    object_id: int = 2,
    evidence: str = "근거",
) -> Triplet:
    return Triplet(
        subject=_entity(f"S{subject_id}", subject_id),
        predicate=predicate,
        object=_entity(f"O{object_id}", object_id),
        item=item,
        source_sentence="원문",
        evidence=evidence,
        tense="past_or_present_fact",
    )


def test_triple_row_carries_evidence_and_source_sentence():
    assert triple_row(_triplet("ACQUIRES", evidence="e")) == {
        "subject_stock_id": 1,
        "relation": "ACQUIRES",
        "object_stock_id": 2,
        "item": None,
        "tense": "past_or_present_fact",
        "evidence": "e",
        "source_sentence": "원문",
    }


def test_triple_row_sorts_symmetric_predicate_ids_only():
    row = triple_row(_triplet("PARTNERS_WITH", subject_id=7, object_id=3))
    assert (row["subject_stock_id"], row["object_stock_id"]) == (3, 7)
    row = triple_row(_triplet("SUPPLIES_TO", item="x", subject_id=7, object_id=3))
    assert (row["subject_stock_id"], row["object_stock_id"]) == (7, 3)


def test_triplet_rows_keeps_first_of_duplicate_key():
    rows = triplet_rows([_triplet(item="양극재"), _triplet(item="하이니켈 양극재")])
    assert [r["item"] for r in rows] == ["양극재"]


def test_triplet_rows_collapses_both_directions_of_symmetric_predicate():
    rows = triplet_rows(
        [
            _triplet("COMPETES_WITH", subject_id=2, object_id=1, evidence="첫"),
            _triplet("COMPETES_WITH", subject_id=1, object_id=2, evidence="둘"),
        ]
    )
    assert rows == [
        {
            "subject_stock_id": 1,
            "relation": "COMPETES_WITH",
            "object_stock_id": 2,
            "item": None,
            "tense": "past_or_present_fact",
            "evidence": "첫",
            "source_sentence": "원문",
        }
    ]


def test_symmetric_self_relation_is_dropped():
    frame = EvaluatedTriple(
        subject=_entity("삼전", 1),
        object=_entity("삼성전자", 1),
        predicate="PARTNERS_WITH",
        source_sentence="원문",
        clause="절",
        evidence="근거",
        tense="past_or_present_fact",
    )
    assert TripletBuilder().build([frame]) == []


def test_triplet_rows_drops_unregistered_predicate():
    assert triplet_rows([_triplet(predicate="REGULATES")]) == []
