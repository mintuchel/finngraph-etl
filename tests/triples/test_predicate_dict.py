from __future__ import annotations

from pipelines.triples.models import Entity, RawTriple
from pipelines.triples.nodes.triple_extractor import build_candidate_triples
from pipelines.triples.ontology.predicate_dict import (
    PREDICATE_DICT,
    REGISTERED_PREDICATES,
    SYMMETRIC_PREDICATES,
)


def test_registered_predicates_are_exactly_the_five():
    assert REGISTERED_PREDICATES == {
        "OWNS_STAKE_IN",
        "ACQUIRES",
        "SUPPLIES_TO",
        "COMPETES_WITH",
        "PARTNERS_WITH",
    }


def test_symmetric_predicates():
    assert SYMMETRIC_PREDICATES == frozenset({"COMPETES_WITH", "PARTNERS_WITH"})
    assert all(PREDICATE_DICT[p].get("symmetric") for p in SYMMETRIC_PREDICATES)
    assert not any(
        PREDICATE_DICT[p].get("symmetric") for p in REGISTERED_PREDICATES - SYMMETRIC_PREDICATES
    )
    assert all(PREDICATE_DICT[p]["irreflexive"] for p in REGISTERED_PREDICATES)


def test_only_supplies_to_has_item_slot():
    with_item = {p for p, e in PREDICATE_DICT.items() if len(e["arguments"]) > 2}
    assert with_item == {"SUPPLIES_TO"}
    assert PREDICATE_DICT["SUPPLIES_TO"]["arguments"]["item"]["types"] == ["PRODUCT"]


def test_prompt_renders_symmetric_tag_and_no_old_predicate():
    from pipelines.triples.prompts.triple_extraction import (
        _REGISTERED_PREDICATES_LIST as rendered,
    )

    assert "- OWNS_STAKE_IN:" in rendered
    assert "- PARTNERS_WITH:" in rendered and "[symmetric" in rendered
    supplies_line = rendered.split("- SUPPLIES_TO:")[1].split("\n")[0]
    assert "[symmetric" not in supplies_line
    assert "INVESTS_IN" not in rendered


def test_candidate_triples_drop_unregistered_predicate():
    ents = [
        Entity(text="A사", stock_id=1),
        Entity(text="B사", stock_id=2),
    ]
    s = "A사는 B사에 투자했다."
    raw = RawTriple(
        source_sentence=s, clause=s, predicate="INVESTS_IN", subject="A사", object="B사"
    )
    assert build_candidate_triples([raw], ents, s) == []


def test_supplies_to_excludes_transfers_of_technology_and_rights():
    description = PREDICATE_DICT["SUPPLIES_TO"]["description"]
    assert "NOT a supply" in description
    for term in ("기술이전", "라이선스", "기술수출"):
        assert term in description
    assert "contract manufacturing" in description
    item = PREDICATE_DICT["SUPPLIES_TO"]["arguments"]["item"]["description"]
    assert "technology" in item and "right" in item


def test_owns_stake_in_excludes_disposals():
    description = PREDICATE_DICT["OWNS_STAKE_IN"]["description"]
    for term in ("매각", "처분", "블록딜"):
        assert term in description
