"""관련성 필터 평가 — Mock 케이스 파일로 jev 관련성 필터만 돈다.

gold/<case>/<name>.json 하나가 기사 하나다 (스키마는 dataset.py). 파일의 기업 목록을
`_title_stocks` 로, 첫 번째 기업을 검색 종목으로 그대로 투입하고, 운영 경로의
`filter_relevant_news` 가 제목 종목마다 is_company·valid·유형을 골드대로 내는지를 본다. 운영과
같이 제목 종목 전부를 판정하므로 채점 행도 기업마다 하나다. 기사는 기업이 하나라도 통과하면
passed 다. 제목 매처·본문 단계는 돌리지 않는다.

실행: .venv/bin/python -m evals.relevance.run [--limit N] [--dry-run] [--model jev-1.14.0]
  --dry-run  jev 없이 케이스 파일을 읽고 검증한 뒤 첫 케이스의 state·질문 JSON 만 출력
  --model    JEV_MODEL 을 덮어쓴다 (별칭 jev-latest 는 릴리스마다 바뀌므로 수치를 고정하려면 버전을 박는다)
런 파일의 기업 행에 jev 원시 확률(`scores`: is_company·has_deal·has_benefit·has_risk)이 남아
`evals.relevance.tune` 이 임계값을 재호출 없이 스윕한다.
"""

from __future__ import annotations

import argparse
import json
import os
from collections import Counter
from pathlib import Path
from typing import Any

from evals.common.report import fmt_prf, save_run
from evals.relevance.dataset import build_item, gold_bucket, gold_passes, load_cases
from evals.relevance.metrics import article_stage, company_stage

STAGE_DIR = Path(__file__).resolve().parent
GOLD_DIR = STAGE_DIR / "gold"


def print_dataset(cases: list[dict[str, Any]]) -> None:
    by_case: Counter[str] = Counter()
    companies: Counter[str] = Counter()
    passing: Counter[str] = Counter()
    for c in cases:
        by_case[c["case"]] += 1
        companies[c["case"]] += len(c["companies"])
        passing[c["case"]] += sum(gold_passes(comp) for comp in c["companies"])
    total = sum(companies.values())
    print(
        f"케이스 파일 {len(cases)}건, 판정 기업(제목 종목) {total}개 (통과 {sum(passing.values())})"
    )
    for case in sorted(by_case):
        print(
            f"  {case:<18} 기사 {by_case[case]:>3}  기업 {companies[case]:>3}  "
            f"통과 {passing[case]:>3}"
        )


def print_first_case(case: dict[str, Any]) -> None:
    """첫 케이스가 jev 에 어떻게 가는지 — state 와 질문 JSON."""
    from pipelines.news.prompts.relevance import build_questions
    from pipelines.news.transformers.filters.relevance_filter import (
        ArticleInput,
        build_state,
        title_stocks_of,
    )

    item = build_item(case)
    article = ArticleInput(
        title=item["title"],
        companies=tuple(
            {"surface": c["surface"], "name": c["name"]} for c in title_stocks_of(item)
        ),
    )
    questions = {k: q.model_dump() for k, q in build_questions(len(article.companies)).items()}
    print(f"\n[{case['id']}] state:")
    print(json.dumps(build_state(article), ensure_ascii=False, indent=2))
    print(f"\n[{case['id']}] questions ({len(questions)}):")
    print(json.dumps(questions, ensure_ascii=False, indent=2))


def evaluate(
    items: list[dict[str, Any]], result: Any
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]:
    """필터가 돈 item 들에서 기업 행·기사 행을 만들고 지표를 낸다. (summary 일부, 기업 행, 기사 행)."""
    bucket_of: dict[str, str] = {}
    for bucket in ("passed", "invalid", "failed"):
        for item in getattr(result, bucket):
            bucket_of[item["_case_id"]] = bucket

    company_rows = []
    article_rows = []
    for item in items:
        case = item["_case"]
        case_id = item["_case_id"]
        judgements = item.get("_relevance_judgements") or []
        for i, comp in enumerate(case["companies"]):
            j = judgements[i] if i < len(judgements) else None
            company_rows.append(
                {
                    "case_id": case_id,
                    "case": case["case"],
                    "surface": comp["surface"],
                    "name": comp["name"],
                    "is_query": i == 0,
                    "predicted_is_company": j["is_company"] if j else None,
                    "predicted_valid": j["valid"] if j else None,
                    "predicted_pass": (j["is_company"] and j["valid"]) if j else None,
                    "predicted_type": (f"has_{j['type']}" if j["type"] else "") if j else None,
                    "scores": j["scores"] if j else None,
                    "gold_is_company": comp["is_company"],
                    "gold_valid": comp["valid"],
                    "gold_pass": gold_passes(comp),
                    "gold_type": comp["type"],
                }
            )
        article_rows.append(
            {
                "case_id": case_id,
                "case": case["case"],
                "headline": case["title"],
                "predicted_bucket": bucket_of[case_id],
                "gold_bucket": gold_bucket(case),
            }
        )

    by_case = {}
    for case_name in sorted({r["case"] for r in article_rows}):
        by_case[case_name] = {
            "articles": sum(1 for r in article_rows if r["case"] == case_name),
            "company_stage": company_stage([r for r in company_rows if r["case"] == case_name]),
            "article_stage": article_stage([r for r in article_rows if r["case"] == case_name]),
        }
    summary = {
        "company_stage": company_stage(company_rows),
        "article_stage": article_stage(article_rows),
        "by_case": by_case,
    }
    return summary, company_rows, article_rows


def print_report(
    summary: dict[str, Any], company_rows: list[dict[str, Any]], article_rows: list[dict[str, Any]]
) -> None:
    cs = summary["company_stage"]
    ar = summary["article_stage"]
    print()
    print(fmt_prf("기업 단계(통과 = is_company ∧ valid)", cs))
    print(
        f"  유형 일치(골드·예측 모두 통과한 기업 {cs['type_judged']}개) {cs['type_accuracy']:.3f}"
    )
    print(
        f"  is_company 정확도 {cs['is_company_accuracy']:.3f}  "
        f"valid 정확도(골드 is_company 기업 {cs['valid_judged']}개) {cs['valid_accuracy']:.3f}  "
        f"판정 {cs['judged']} / {cs['companies']}"
    )
    print(
        f"기사 단계 일치 {ar['agreement_rate']:.1%} ({ar['articles']}건)  "
        f"예측 {ar['predicted']}  골드 {ar['gold']}  confusion {ar['confusion']}"
    )
    print("\n케이스별:")
    for case, m in summary["by_case"].items():
        c = m["company_stage"]
        pw = (
            f"P {c['precision']:.3f} R {c['recall']:.3f} F1 {c['f1']:.3f}"
            if c["tp"] + c["fn"] + c["fp"]
            else "(통과 없음, 오탐 0)"
        )
        print(
            f"  {case:<18} 기사 {m['articles']:>3}  기업 {c['companies']:>3}  {pw:<32} "
            f"(fp {c['fp']} fn {c['fn']})  기사 일치 {m['article_stage']['agreement_rate']:.0%}"
        )

    errors = [r for r in company_rows if bool(r["predicted_pass"]) != r["gold_pass"]]
    print(f"\n기업 오판 {len(errors)}건:")
    for r in errors:
        sc = r["scores"]
        probs = (
            f"company {sc['is_company']:.2f} deal {sc['has_deal']:.2f} "
            f"benefit {sc['has_benefit']:.2f} risk {sc['has_risk']:.2f}"
            if sc
            else "(판정 없음)"
        )
        pred = (
            f"company={r['predicted_is_company']} valid={r['predicted_valid']}" if sc else "failed"
        )
        print(
            f"  [{r['case_id']}] {r['surface']}  예측 {pred}  "
            f"골드 company={r['gold_is_company']} valid={r['gold_valid']} type={r['gold_type']!r}  {probs}"
        )
    mismatched = [r for r in article_rows if r["predicted_bucket"] != r["gold_bucket"]]
    print(f"\n기사 불일치 {len(mismatched)}건:")
    for r in mismatched:
        print(
            f"  [{r['case_id']}] 예측={r['predicted_bucket']} 골드={r['gold_bucket']}  "
            f"{r['headline']}"
        )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--model", default=None, help="JEV_MODEL 덮어쓰기 (예: jev-1.14.0)")
    args = parser.parse_args()
    if args.model:
        os.environ["JEV_MODEL"] = args.model

    cases = load_cases(GOLD_DIR, args.limit)
    print_dataset(cases)
    if args.dry_run:
        print_first_case(cases[0])
        return

    from pipelines.common.config import get_settings
    from pipelines.news.transformers.filters.relevance_filter import (
        THRESHOLDS,
        filter_relevant_news,
    )

    items = [build_item(c) for c in cases]
    result = filter_relevant_news(items)
    summary, company_rows, article_rows = evaluate(items, result)
    summary = {
        "model": get_settings().jev_model,
        "thresholds": dict(THRESHOLDS),
        **summary,
        "relevance_filter": {
            "passed": len(result.passed),
            "invalid": len(result.invalid),
            "failed": len(result.failed),
        },
    }
    print_report(summary, company_rows, article_rows)
    path = save_run(
        STAGE_DIR,
        summary,
        [{"kind": "company", **r} for r in company_rows]
        + [{"kind": "article", **r} for r in article_rows],
    )
    print(f"\n기록 → {path}")


if __name__ == "__main__":
    main()
