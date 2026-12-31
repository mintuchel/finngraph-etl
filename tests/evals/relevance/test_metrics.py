from __future__ import annotations

from evals.relevance.metrics import article_stage, company_stage


def row(
    pred_pass,
    gold_pass,
    *,
    pred_company=True,
    gold_company=True,
    pred_valid=None,
    gold_valid=None,
    pred_type="has_deal",
    gold_type="has_deal",
):
    if pred_valid is None:
        pred_valid = pred_pass
    if gold_valid is None:
        gold_valid = gold_pass
    return {
        "predicted_pass": pred_pass,
        "predicted_is_company": None if pred_pass is None else pred_company,
        "predicted_valid": None if pred_pass is None else pred_valid,
        "predicted_type": (pred_type if pred_pass else "") if pred_pass is not None else None,
        "gold_type": gold_type if gold_pass else "",
        "gold_pass": gold_pass,
        "gold_is_company": gold_company,
        "gold_valid": gold_valid,
    }


def test_company_stage_counts_pass_prf():
    rows = [row(True, True), row(True, False), row(False, True), row(False, False)]

    m = company_stage(rows)

    assert (m["tp"], m["fp"], m["fn"]) == (1, 1, 1)
    assert m["precision"] == 0.5 and m["recall"] == 0.5 and m["f1"] == 0.5
    assert m["companies"] == 4 and m["judged"] == 4


def test_company_stage_treats_missing_verdict_as_not_passing_and_excludes_it_from_accuracy():
    rows = [row(None, True), row(True, True, pred_company=False)]

    m = company_stage(rows)

    assert (m["tp"], m["fp"], m["fn"]) == (1, 0, 1)
    assert m["judged"] == 1
    assert m["is_company_accuracy"] == 0.0


def test_valid_accuracy_only_counts_companies_that_gold_says_are_the_company():
    rows = [
        row(False, False, gold_company=False, pred_company=False),
        row(True, True),
        row(False, True, pred_valid=False),
    ]

    m = company_stage(rows)

    assert m["valid_judged"] == 2
    assert m["valid_accuracy"] == 0.5
    assert m["is_company_accuracy"] == 1.0


def test_type_accuracy_only_counts_companies_that_pass_in_both_gold_and_prediction():
    rows = [
        row(True, True),
        row(True, True, pred_type="has_benefit"),
        row(True, False),
        row(False, True),
        row(None, True),
    ]

    m = company_stage(rows)

    assert m["type_judged"] == 2
    assert m["type_accuracy"] == 0.5


def test_company_stage_on_empty_rows_is_zero():
    m = company_stage([])
    assert m["f1"] == 0.0 and m["companies"] == 0 and m["is_company_accuracy"] == 0.0


def test_article_stage_agreement_and_confusion():
    rows = [
        {"predicted_bucket": "passed", "gold_bucket": "passed"},
        {"predicted_bucket": "invalid", "gold_bucket": "passed"},
        {"predicted_bucket": "failed", "gold_bucket": "invalid"},
        {"predicted_bucket": "invalid", "gold_bucket": "invalid"},
    ]

    m = article_stage(rows)

    assert m["articles"] == 4
    assert m["agreement_rate"] == 0.5
    assert m["predicted"] == {"passed": 1, "invalid": 2, "failed": 1}
    assert m["gold"] == {"passed": 2, "invalid": 2}
    assert m["confusion"] == {
        "invalid→failed": 1,
        "invalid→invalid": 1,
        "passed→invalid": 1,
        "passed→passed": 1,
    }


def test_article_stage_on_empty_rows():
    assert article_stage([])["agreement_rate"] == 0.0
