from __future__ import annotations

from evals.triples.metrics import match_article


def test_symmetric_predicate_matches_regardless_of_direction():
    pred = [{"subject_stock_id": 1, "relation": "PARTNERS_WITH", "object_stock_id": 2}]
    gold = [{"subject_stock_id": 2, "relation": "PARTNERS_WITH", "object_stock_id": 1}]
    m = match_article(pred, gold)
    assert m["predicted"][0]["match"] == "strict" and m["gold"][0]["match"] == "strict"


def test_directional_predicate_still_requires_direction():
    pred = [{"subject_stock_id": 1, "relation": "ACQUIRES", "object_stock_id": 2}]
    gold = [{"subject_stock_id": 2, "relation": "ACQUIRES", "object_stock_id": 1}]
    m = match_article(pred, gold)
    assert m["predicted"][0]["match"] == "loose"


def _pred(tense="past_or_present_fact", item=None, relation="SUPPLIES_TO"):
    return {
        "subject_stock_id": 1,
        "relation": relation,
        "object_stock_id": 2,
        "tense": tense,
        "item": item,
    }


def test_strict_match_carries_tense_and_item_verdicts():
    from evals.triples.metrics import aggregate

    gold = [
        {
            "subject_stock_id": 1,
            "relation": "SUPPLIES_TO",
            "object_stock_id": 2,
            "tense": "future_or_planned",
            "item": "HBM4 제조용 TC 본더",
        }
    ]
    m = match_article([_pred(item="TC 본더")], gold)

    assert m["predicted"][0]["item_ok"] is True and m["predicted"][0]["tense_ok"] is False
    summary = aggregate([{"matched": m}])
    assert summary["tense"] == {"hit": 0, "total": 1, "accuracy": 0.0}
    assert summary["item"] == {"hit": 1, "total": 1, "accuracy": 1.0}


def test_item_is_not_scored_when_gold_has_none():
    gold = [{"subject_stock_id": 1, "relation": "ACQUIRES", "object_stock_id": 2, "tense": None}]
    m = match_article([_pred(relation="ACQUIRES")], gold)

    assert "item_ok" not in m["predicted"][0] and "tense_ok" not in m["predicted"][0]


def test_item_matches_ignores_whitespace_and_needs_both_sides():
    from evals.triples.metrics import item_matches

    assert item_matches("LFP양극재", "LFP 양극재")
    assert not item_matches("음극재", "LFP 양극재")
    assert not item_matches(None, "LFP 양극재")


def test_entities_are_scored_by_stock_against_gold_company():
    from evals.triples.metrics import aggregate, match_entities

    roles = {1: "company", 2: "company", 3: "company", 4: "not_company"}
    entities = match_entities({1, 3, 4}, roles)

    assert entities == {"tp": [1, 3], "fp": [4], "fn": [2]}
    summary = aggregate([{"matched": match_article([], []), "entities": entities}])
    assert (summary["entities"]["tp"], summary["entities"]["fp"], summary["entities"]["fn"]) == (
        2,
        1,
        1,
    )
