"""삼중항 평가 지표.

삼중항
    strict: (subject, relation, object) 일치. 골드의 alt_relations 도 인정. optional 골드는 있으면 TP,
    없어도 FN 아님. 대칭 술어(COMPETES_WITH·PARTNERS_WITH)는 strict 에서도 방향을 무시한다.
    loose: 방향·술어를 무시한 기업 쌍 일치 — 관계는 봤지만 술어·방향을 틀린 경우를 가른다.
    tense·item: strict 로 맞춘 삼중항 안에서만 본다.
엔티티
    종목 단위. 그래프가 엔티티로 남긴 종목과 골드 role 이 company 인 종목을 견준다.
"""

from __future__ import annotations

import re
from typing import Any

from evals.common.metrics import prf
from pipelines.triples.ontology.predicate_dict import SYMMETRIC_PREDICATES

Key = tuple[int, str, int]

_WHITESPACE = re.compile(r"\s+")


def item_matches(predicted: str | None, gold: str | None) -> bool:
    """품목 구 일치 — 공백을 지우고 한쪽이 다른 쪽을 품으면 같다고 본다.

    품목은 원문 구라 수식어를 어디까지 잘랐는지가 흔들린다("TC 본더" / "HBM4 제조용 TC 본더").
    """
    if not predicted or not gold:
        return False
    p, g = _WHITESPACE.sub("", predicted), _WHITESPACE.sub("", gold)
    return p in g or g in p


def match_article(predicted: list[dict[str, Any]], gold: list[dict[str, Any]]) -> dict[str, Any]:
    """문서 한 건의 strict/loose 매칭. 예측·골드 항목마다 결과 표시를 붙인 사본을 돌려준다.

    strict 로 맞은 예측에는 짝 골드의 tense·item 과 견준 `tense_ok`·`item_ok` 가 붙는다
    (골드에 그 값이 없으면 키가 없다)."""
    gold_left = list(range(len(gold)))
    pred_rows = [dict(p, match="fp") for p in predicted]
    gold_rows = [dict(g, match="fn") for g in gold]

    for p in pred_rows:
        for gi in list(gold_left):
            g = gold_rows[gi]
            relations = {g["relation"], *g.get("alt_relations", [])}
            if p["relation"] not in relations:
                continue
            if p["relation"] in SYMMETRIC_PREDICATES:
                same_ends = {p["subject_stock_id"], p["object_stock_id"]} == {
                    g["subject_stock_id"],
                    g["object_stock_id"],
                }
            else:
                same_ends = (
                    p["subject_stock_id"] == g["subject_stock_id"]
                    and p["object_stock_id"] == g["object_stock_id"]
                )
            if same_ends:
                p["match"] = "strict"
                p["gold_index"] = gi
                g["match"] = "strict"
                if g.get("tense") and p.get("tense"):
                    p["tense_ok"] = p["tense"] == g["tense"]
                if g.get("item"):
                    p["item_ok"] = item_matches(p.get("item"), g["item"])
                gold_left.remove(gi)
                break
    for p in pred_rows:
        if p["match"] != "fp":
            continue
        for gi in list(gold_left):
            g = gold_rows[gi]
            if {p["subject_stock_id"], p["object_stock_id"]} == {
                g["subject_stock_id"],
                g["object_stock_id"],
            }:
                p["match"] = "loose"
                p["gold_index"] = gi
                g["match"] = "loose"
                gold_left.remove(gi)
                break
    for g in gold_rows:
        if g["match"] == "fn" and g.get("optional"):
            g["match"] = "optional_miss"
    return {"predicted": pred_rows, "gold": gold_rows}


def match_entities(entity_stock_ids: set[int], roles: dict[int, str]) -> dict[str, Any]:
    """문서 한 건의 엔티티 채점. roles 는 stock_id → 골드 role.

    그래프가 엔티티로 남긴 종목 중 골드 company 가 tp, 나머지(not_company)가 fp, 남기지 않은 골드
    company 가 fn 이다."""
    companies = {sid for sid, role in roles.items() if role == "company"}
    return {
        "tp": sorted(entity_stock_ids & companies),
        "fp": sorted(entity_stock_ids - companies),
        "fn": sorted(companies - entity_stock_ids),
    }


def _ratio(hit: int, total: int) -> dict[str, float]:
    return {"hit": hit, "total": total, "accuracy": hit / total if total else 0.0}


def aggregate(per_article: list[dict[str, Any]]) -> dict[str, Any]:
    strict_tp = loose_tp = fp = fn = 0
    tense_hit = tense_total = item_hit = item_total = 0
    has_total = has_hit = 0
    entity_tp = entity_fp = entity_fn = 0
    for row in per_article:
        preds, golds = row["matched"]["predicted"], row["matched"]["gold"]
        for p in preds:
            if p["match"] == "strict":
                strict_tp += 1
                if "tense_ok" in p:
                    tense_total += 1
                    tense_hit += int(p["tense_ok"])
                if "item_ok" in p:
                    item_total += 1
                    item_hit += int(p["item_ok"])
            elif p["match"] == "loose":
                loose_tp += 1
            else:
                fp += 1
        for g in golds:
            if g["match"] == "fn":
                fn += 1
        gold_has = any(not g.get("optional") for g in golds)
        has_total += 1
        has_hit += int(bool(preds) == gold_has)
        entities = row.get("entities")
        if entities:
            entity_tp += len(entities["tp"])
            entity_fp += len(entities["fp"])
            entity_fn += len(entities["fn"])
    return {
        "strict": prf(strict_tp, fp + loose_tp, fn + loose_tp),
        "loose": prf(strict_tp + loose_tp, fp, fn),
        "tense": _ratio(tense_hit, tense_total),
        "item": _ratio(item_hit, item_total),
        "entities": prf(entity_tp, entity_fp, entity_fn),
        "has_triples_accuracy": has_hit / has_total if has_total else 0.0,
        "articles": has_total,
    }
