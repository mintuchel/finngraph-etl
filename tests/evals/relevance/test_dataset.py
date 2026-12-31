from __future__ import annotations

import json
from pathlib import Path

import pytest

from evals.relevance.dataset import build_item, gold_bucket, gold_passes, load_cases


def company(surface, name=None, is_company=True, valid=True, type=None):
    if type is None:
        type = "has_deal" if valid else ""
    return {
        "surface": surface,
        "name": name or surface,
        "is_company": is_company,
        "type": type,
        "valid": valid,
    }


CASE = {
    "title": "SNT에너지, 남부발전 1천282억 수주에 9% 상승",
    "companies": [company("SNT에너지"), company("남부발전")],
}


def write(tmp_path: Path, rec: dict, *, case="deal", name="01_snt") -> Path:
    d = tmp_path / case
    d.mkdir(parents=True, exist_ok=True)
    path = d / f"{name}.json"
    path.write_text(json.dumps(rec, ensure_ascii=False), encoding="utf-8")
    return path


def test_load_cases_takes_case_from_folder_and_sorts_by_folder_then_name(tmp_path):
    write(
        tmp_path, {**CASE, "companies": [company("A", type="has_risk")]}, case="risk", name="02_b"
    )
    write(tmp_path, CASE, case="deal", name="10_z")
    write(tmp_path, CASE, case="deal", name="02_a")

    cases = load_cases(tmp_path)

    assert [c["id"] for c in cases] == ["deal/02_a", "deal/10_z", "risk/02_b"]
    assert [c["case"] for c in cases] == ["deal", "deal", "risk"]
    assert cases[0]["title"] == CASE["title"]
    assert load_cases(tmp_path, limit=2)[-1]["id"] == "deal/10_z"


def test_explicit_case_must_match_folder(tmp_path):
    write(tmp_path, {**CASE, "case": "risk"}, case="deal")

    with pytest.raises(RuntimeError, match="폴더 이름과 다르다"):
        load_cases(tmp_path)


def test_folder_must_be_a_gate_or_drop(tmp_path):
    write(tmp_path, CASE, case="homonym")

    with pytest.raises(RuntimeError, match="deal, benefit, risk, drop 중 하나"):
        load_cases(tmp_path)


@pytest.mark.parametrize(
    "case, type", [("deal", "has_deal"), ("benefit", "has_benefit"), ("risk", "has_risk")]
)
def test_gate_folder_requires_the_query_company_type(tmp_path, case, type):
    other = next(t for t in ("has_deal", "has_benefit") if t != type)
    rec = {**CASE, "companies": [company("A", type=other), company("B", type=type)]}
    write(tmp_path, rec, case=case)

    with pytest.raises(RuntimeError, match=f"type='{type}'"):
        load_cases(tmp_path)

    write(tmp_path, {**CASE, "companies": [company("A", type=type)]}, case=case)
    assert load_cases(tmp_path)[0]["case"] == case


def test_gate_folder_requires_the_query_company_to_be_the_company(tmp_path):
    rec = {**CASE, "companies": [company("대상", is_company=False, valid=False)]}
    write(tmp_path, rec, case="deal")

    with pytest.raises(RuntimeError, match="type='has_deal'"):
        load_cases(tmp_path)


def test_drop_folder_requires_an_empty_type(tmp_path):
    write(tmp_path, CASE, case="drop")

    with pytest.raises(RuntimeError, match="type=''"):
        load_cases(tmp_path)

    dropped = {**CASE, "companies": [company("A", is_company=False, valid=False)]}
    write(tmp_path, dropped, case="drop")
    assert load_cases(tmp_path)[0]["case"] == "drop"


def test_empty_gold_dir_is_an_error(tmp_path):
    with pytest.raises(RuntimeError, match="케이스 파일이 없다"):
        load_cases(tmp_path)


@pytest.mark.parametrize(
    "rec, message",
    [
        ({"companies": CASE["companies"]}, "title 가 없다"),
        ({"title": "t"}, "companies 가 없다"),
        ({"title": "t", "companies": []}, "비어 있다"),
        ({"title": "t", "companies": [{"surface": "A", "name": "A"}]}, "is_company"),
        ({"title": "t", "companies": [company("A", is_company="yes")]}, "true/false"),
        ({"title": "t", "companies": [company("A", is_company=False, valid=True)]}, "valid=true"),
        ({"title": "t", "companies": [company("A", type="has_event")]}, "has_deal, has_benefit"),
        ({"title": "t", "companies": [company("A", type="")]}, "valid=True 인데 type=''"),
        ({"title": "t", "companies": [company("A", valid=False, type="has_risk")]}, "valid=False"),
    ],
)
def test_validation_errors(tmp_path, rec, message):
    write(tmp_path, rec)

    with pytest.raises(RuntimeError, match=message):
        load_cases(tmp_path)


def test_gold_bucket_passes_when_any_title_company_passes():
    assert gold_passes(company("A")) is True
    assert gold_passes(company("A", valid=False)) is False
    assert gold_passes(company("A", is_company=False, valid=False)) is False
    assert gold_bucket({"companies": [company("A"), company("B", valid=False)]}) == "passed"
    assert gold_bucket({"companies": [company("A", valid=False), company("B")]}) == "passed"
    both_fail = [company("A", valid=False), company("B", is_company=False, valid=False)]
    assert gold_bucket({"companies": both_fail}) == "invalid"


def test_build_item_has_title_stocks_and_query_stock_in_file_order(tmp_path):
    write(
        tmp_path,
        {**CASE, "companies": [company("LG엔솔", "LG에너지솔루션"), company("SK")]},
    )
    case = load_cases(tmp_path)[0]

    item = build_item(case)

    assert item["title"] == CASE["title"]
    assert item["_title_stocks"] == [
        {"stock_id": 1, "name": "LG에너지솔루션", "surface": "LG엔솔"},
        {"stock_id": 2, "name": "SK", "surface": "SK"},
    ]
    assert item["_query_stock"] == {"stock_id": 1, "name": "LG에너지솔루션"}
    assert item["_case_id"] == "deal/01_snt"
    assert item["_case"] is case
