"""러너의 채점을 가짜 judge 로 검증한다 — jev 는 부르지 않는다."""

from __future__ import annotations

import json
from pathlib import Path

from evals.relevance.dataset import build_item, load_cases
from evals.relevance.run import evaluate
from pipelines.news.transformers.filters.relevance_filter import (
    ArticleVerdict,
    CompanyVerdict,
    filter_relevant_news,
)


def company(surface, is_company=True, valid=True, type=None):
    if type is None:
        type = "has_deal" if valid else ""
    return {
        "surface": surface,
        "name": surface,
        "is_company": is_company,
        "type": type,
        "valid": valid,
    }


def write(tmp_path: Path, case: str, name: str, title: str, companies: list[dict]) -> None:
    d = tmp_path / case
    d.mkdir(parents=True, exist_ok=True)
    (d / f"{name}.json").write_text(
        json.dumps({"title": title, "companies": companies}, ensure_ascii=False), encoding="utf-8"
    )


def scores(is_company=0.9, has_deal=0.1, has_benefit=0.1, has_risk=0.1):
    return {
        "is_company": is_company,
        "has_deal": has_deal,
        "has_benefit": has_benefit,
        "has_risk": has_risk,
    }


def make_judge(verdicts_by_surface: dict[str, tuple[bool, str | None, dict]], fail_titles=()):
    """표기마다 (is_company, 통과 유형 또는 None, scores) 를 정한 judge. 유형이 None 이면 valid=false.

    fail_titles 의 기사는 예외를 던진다."""

    async def judge(article):
        if article.title in fail_titles:
            raise RuntimeError("jev down")
        companies = []
        for c in article.companies:
            is_company, link_type, sc = verdicts_by_surface[c["surface"]]
            companies.append(
                CompanyVerdict(
                    name=c["surface"],
                    is_company=is_company,
                    valid=link_type is not None,
                    type=link_type if is_company else None,
                    scores=sc,
                )
            )
        return ArticleVerdict(companies=companies)

    return judge


def test_evaluate_scores_every_title_stock_with_its_type_and_keeps_raw_scores(tmp_path):
    write(
        tmp_path,
        "deal",
        "1",
        "SNT에너지, 남부발전 수주",
        [company("SNT에너지"), company("남부발전")],
    )
    write(
        tmp_path,
        "drop",
        "2",
        "우리로 상한가…한국첨단소재도 동반 상승",
        [company("한국첨단소재", valid=False), company("우리로")],
    )
    write(
        tmp_path,
        "drop",
        "3",
        "삼성전자, 임직원 대상 성과급",
        [company("대상", is_company=False, valid=False), company("삼성전자", valid=False)],
    )
    write(
        tmp_path,
        "benefit",
        "4",
        "한화엔진 기대감에 강세",
        [company("한화엔진", type="has_benefit")],
    )
    judge = make_judge(
        {
            "SNT에너지": (True, "deal", scores(has_deal=0.9)),
            "남부발전": (True, "benefit", scores(has_benefit=0.8)),
            "한국첨단소재": (True, "deal", scores(has_deal=0.7)),
            "우리로": (True, "deal", scores(has_deal=0.9)),
            "대상": (False, None, scores(is_company=0.1)),
            "삼성전자": (True, None, scores()),
            "한화엔진": (True, None, scores(has_benefit=0.3)),
        }
    )
    items = [build_item(c) for c in load_cases(tmp_path)]

    result = filter_relevant_news(items, judge, 2)
    summary, company_rows, article_rows = evaluate(items, result)

    cs = summary["company_stage"]
    assert (cs["tp"], cs["fp"], cs["fn"]) == (3, 1, 1)
    assert cs["companies"] == 7 and cs["judged"] == 7
    assert cs["is_company_accuracy"] == 1.0
    assert cs["valid_judged"] == 6
    assert cs["valid_accuracy"] == 4 / 6
    assert cs["type_judged"] == 3
    assert cs["type_accuracy"] == 2 / 3

    ar = summary["article_stage"]
    assert ar["articles"] == 4
    assert ar["agreement_rate"] == 0.75
    assert ar["confusion"] == {
        "invalid→invalid": 1,
        "passed→invalid": 1,
        "passed→passed": 2,
    }

    assert set(summary["by_case"]) == {"deal", "benefit", "drop"}
    assert summary["by_case"]["drop"]["company_stage"]["fp"] == 1
    assert summary["by_case"]["drop"]["article_stage"]["agreement_rate"] == 1.0
    assert summary["by_case"]["benefit"]["article_stage"]["agreement_rate"] == 0.0

    by_surface = {r["surface"]: r for r in company_rows}
    assert set(by_surface) == {
        "SNT에너지",
        "남부발전",
        "한국첨단소재",
        "우리로",
        "대상",
        "삼성전자",
        "한화엔진",
    }
    assert {s for s, r in by_surface.items() if r["is_query"]} == {
        "SNT에너지",
        "한국첨단소재",
        "대상",
        "한화엔진",
    }
    assert by_surface["남부발전"]["predicted_type"] == "has_benefit"
    assert by_surface["남부발전"]["gold_type"] == "has_deal"
    assert by_surface["삼성전자"]["predicted_type"] == ""
    assert by_surface["한국첨단소재"]["scores"] == scores(has_deal=0.7)
    assert by_surface["한국첨단소재"]["predicted_pass"] is True
    assert by_surface["한국첨단소재"]["gold_pass"] is False
    assert by_surface["한국첨단소재"]["gold_type"] == ""
    assert [r["case_id"] for r in article_rows] == ["benefit/4", "deal/1", "drop/2", "drop/3"]


def test_failed_article_rows_have_no_scores_and_count_as_not_passing(tmp_path):
    write(tmp_path, "deal", "1", "A 기사", [company("A")])
    write(tmp_path, "deal", "2", "B 기사", [company("B"), company("C", valid=False)])
    judge = make_judge({"A": (True, "deal", scores(has_deal=0.9))}, fail_titles=("B 기사",))
    items = [build_item(c) for c in load_cases(tmp_path)]

    result = filter_relevant_news(items, judge, 2)
    summary, company_rows, article_rows = evaluate(items, result)

    assert summary["company_stage"]["fn"] == 1
    assert summary["company_stage"]["judged"] == 1
    failed = [r for r in company_rows if r["case_id"] == "deal/2"]
    assert [r["surface"] for r in failed] == ["B", "C"]
    assert all(
        r["scores"] is None and r["predicted_pass"] is None and r["predicted_type"] is None
        for r in failed
    )
    assert article_rows[1]["predicted_bucket"] == "failed"
    assert summary["article_stage"]["confusion"] == {"passed→failed": 1, "passed→passed": 1}
