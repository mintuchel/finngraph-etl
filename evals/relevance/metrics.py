"""관련성 필터 평가 지표. 순수 함수만."""

from __future__ import annotations

from collections import Counter
from typing import Any

from evals.common.metrics import prf

BUCKETS = ("passed", "invalid", "failed")


def company_stage(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """판정 기업 하나 = 행 하나. 통과(is_company ∧ valid) 여부 이진 P/R/F1 과 두 판정·유형의 정확도.

    predicted_pass 가 None 인 행(호출 실패)은 통과하지 않은 것으로 센다 — 운영에서도 연결되지 않는다.
    is_company·valid 정확도는 판정이 있는 행에서만 잰다. valid 정확도는 골드 is_company 가 true 인
    기업만 본다 — 그 기업이 아니면 valid 는 정의상 false 라 맞히기 쉽다. 유형 정확도는 골드와 예측이
    모두 통과한 기업에서 통과 유형(has_deal·has_risk·has_benefit)이 같은 비율이다.
    """
    tp = fp = fn = 0
    judged = 0
    company_hit = 0
    valid_total = valid_hit = 0
    type_total = type_hit = 0
    for r in rows:
        pred = bool(r["predicted_pass"])
        gold = r["gold_pass"]
        if pred and gold:
            tp += 1
            type_total += 1
            type_hit += int(r["predicted_type"] == r["gold_type"])
        elif pred:
            fp += 1
        elif gold:
            fn += 1
        if r["predicted_pass"] is None:
            continue
        judged += 1
        company_hit += int(r["predicted_is_company"] == r["gold_is_company"])
        if r["gold_is_company"]:
            valid_total += 1
            valid_hit += int(r["predicted_valid"] == r["gold_valid"])
    return {
        **prf(tp, fp, fn),
        "companies": len(rows),
        "judged": judged,
        "is_company_accuracy": company_hit / judged if judged else 0.0,
        "valid_accuracy": valid_hit / valid_total if valid_total else 0.0,
        "valid_judged": valid_total,
        "type_accuracy": type_hit / type_total if type_total else 0.0,
        "type_judged": type_total,
    }


def article_stage(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """기사 하나 = 행 하나. 운영 결과 버킷(passed/invalid/failed)과 골드 버킷(passed/invalid)의 일치율.

    failed 는 골드와 일치할 수 없다(재시도 대상). confusion 은 "gold→pred" 쌍의 건수.
    """
    confusion: Counter[str] = Counter(f"{r['gold_bucket']}→{r['predicted_bucket']}" for r in rows)
    agree = sum(1 for r in rows if r["predicted_bucket"] == r["gold_bucket"])
    return {
        "articles": len(rows),
        "agreement_rate": agree / len(rows) if rows else 0.0,
        "predicted": {b: sum(1 for r in rows if r["predicted_bucket"] == b) for b in BUCKETS},
        "gold": {b: sum(1 for r in rows if r["gold_bucket"] == b) for b in BUCKETS[:2]},
        "confusion": dict(sorted(confusion.items())),
    }
