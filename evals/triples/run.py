"""삼중항 추출 평가 — 운영 워크플로를 그대로 돌린다.

`extract_document(title, body)`: entity_extractor(사전) → entity_filter(jev) → TripleExtractor(1단) →
TripleEvaluator(2단) → TripletBuilder(3단) → triple_row. 뉴스 job 이 타는 길과 같다. 다른 것은
종목 사전뿐이다 — 골든셋 파일의 mentions 로 만든 작은 StockMatcher 를 쓴다 (dataset.py).

채점: 엔티티(그래프가 남긴 종목 vs 골드 role=company), 삼중항 (주체, 술어, 객체) strict/loose, strict 로
맞춘 삼중항의 tense·item, 문서별 삼중항 유무.

실행: .venv/bin/python -m evals.triples.run [--category 이름 ...] [--limit N] [--gold-entities] [--dry-run]
  --dry-run        LLM·jev 없이 파일을 읽고 검증만 — 문서별 골드 건수와 사전 매치를 출력
  --gold-entities  엔티티 필터(jev)를 부르지 않고 골드 role 로 답한다 — 1·2단만 떼어 볼 때. 엔티티
                   지표는 뜻이 없어 내지 않는다
"""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path
from typing import Any

from evals.common.report import fmt_prf, save_run
from evals.triples.dataset import UNLABELED, build_item, load_cases
from evals.triples.metrics import aggregate, match_article, match_entities

STAGE_DIR = Path(__file__).resolve().parent
GOLD_DIR = STAGE_DIR / "gold"


def gold_judge(item: dict[str, Any]):
    """jev 자리에 끼우는 judge — 골드 role 을 그대로 답한다."""
    from pipelines.triples.nodes.entity_filter import EntityJudgement, EntityJudgementList

    role_by_surface = {
        surface: mention["role"]
        for mention in item["_case"]["mentions"]
        for surface in mention["surfaces"]
    }

    async def judge(title, text, candidates):
        return EntityJudgementList(
            judgements=[
                EntityJudgement(entity=c["surface"], role=role_by_surface[c["surface"]])
                for c in candidates
            ]
        )

    return judge


async def extract(
    item: dict[str, Any], entity_filter, extractor, evaluator
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """문서 하나를 운영 워크플로에 넣고 (적재 행, 부가 정보)를 돌려준다."""
    from pipelines.triples.workflow import extract_document, triplet_rows

    result = await extract_document(
        item["title"],
        item["body"],
        entity_filter=entity_filter,
        extractor=extractor,
        evaluator=evaluator,
        stock_matcher=item["_stock_matcher"],
    )
    found = result.found
    info: dict[str, Any] = {
        "mentions": [m.text for m in found.mentions],
        "entities": [e.text for e in found.entities],
        "entity_stock_ids": sorted({e.stock_id for e in found.entities}),
        "judgements": {j.entity: j.role for j in found.judgements},
        "scores": {j.entity: j.scores for j in found.judgements},
        "candidates": len(result.candidates),
        "rejected_by_evaluator": len(result.candidates) - len(result.evaluated),
    }
    return triplet_rows(result.triplets), info


async def run_all(items: list[dict[str, Any]], gold_entities: bool, concurrency: int):
    from pipelines.triples.nodes.entity_filter import EntityFilter
    from pipelines.triples.nodes.triple_evaluator import TripleEvaluator
    from pipelines.triples.nodes.triple_extractor import TripleExtractor

    shared_filter = None if gold_entities else EntityFilter()
    extractor, evaluator = TripleExtractor(), TripleEvaluator()
    semaphore = asyncio.Semaphore(max(1, concurrency))

    async def one(item: dict[str, Any]):
        entity_filter = EntityFilter(gold_judge(item)) if gold_entities else shared_filter
        async with semaphore:
            try:
                predicted, info = await extract(item, entity_filter, extractor, evaluator)
            except Exception as exc:
                predicted, info = [], {"error": f"{type(exc).__name__}: {exc}"}
        print(
            f"  [{item['_case_id']}] 예측 {len(predicted)} / 골드 {len(item['_gold_triples'])}"
            f"  {info.get('error', '')}"
        )
        return item, predicted, info

    try:
        return await asyncio.gather(*(one(item) for item in items))
    finally:
        if shared_filter is not None:
            await shared_filter.aclose()


def fmt_triple(names: dict[int, str], t: dict[str, Any]) -> str:
    return (
        f"{names.get(t['subject_stock_id'], t['subject_stock_id'])} -{t['relation']}-> "
        f"{names.get(t['object_stock_id'], t['object_stock_id'])}"
        f" item={t.get('item')!r} tense={t.get('tense')}"
    )


def fmt_ratio(name: str, m: dict[str, float]) -> str:
    return f"{name:<28} {m['accuracy']:.1%}  ({m['hit']}/{m['total']})"


def print_summary(summary: dict[str, Any], gold_entities: bool) -> None:
    print()
    if not gold_entities:
        print(fmt_prf("엔티티 (실제 회사 종목)", summary["entities"]))
    print(fmt_prf("strict (s,p,o)", summary["strict"]))
    print(fmt_prf("loose (기업 쌍)", summary["loose"]))
    print(fmt_ratio("tense (strict 안)", summary["tense"]))
    print(fmt_ratio("item (strict 안)", summary["item"]))
    print(
        f"삼중항 유무 정확도 {summary['has_triples_accuracy']:.1%}   "
        f"호출 실패 {summary['errors']}건   2단이 버린 후보 {summary['rejected_by_evaluator']}건"
    )
    print("\n분류별:")
    for category, m in summary["by_category"].items():
        print(
            f"  {category:<10} 문서 {m['articles']:>2}  strict P {m['strict']['precision']:.3f}"
            f" R {m['strict']['recall']:.3f} F1 {m['strict']['f1']:.3f}"
            f"   loose F1 {m['loose']['f1']:.3f}   엔티티 F1 {m['entities']['f1']:.3f}"
            f"   유무 {m['has_triples_accuracy']:.0%}"
        )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--gold-entities", action="store_true")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument(
        "--category",
        action="append",
        default=None,
        help="이 분류 폴더만 (여러 번 지정 가능). 예: --category 반도체 --category 조선",
    )
    args = parser.parse_args()

    cases = load_cases(GOLD_DIR, None)
    if args.category:
        cases = [c for c in cases if c["category"] in set(args.category)]
    unlabeled = [c["id"] for c in cases if c["label_status"] == UNLABELED]
    cases = [c for c in cases if c["label_status"] != UNLABELED][: args.limit]
    items = [build_item(c) for c in cases]
    by_category: dict[str, int] = {}
    for c in cases:
        by_category[c["category"]] = by_category.get(c["category"], 0) + 1
    mode = "골드 엔티티" if args.gold_entities else "엔티티 필터(jev) 포함"
    print(f"삼중항 추출 {len(items)}건 — 운영 워크플로 전체, {mode}")
    print("  " + ", ".join(f"{k} {v}" for k, v in by_category.items()))
    if unlabeled:
        print(f"  라벨 없는 파일 {len(unlabeled)}건은 뺐다: {', '.join(unlabeled[:5])} …")
    if args.dry_run:
        for item in items:
            mentions = item["_case"]["mentions"]
            companies = [m["name"] for m in mentions if m["role"] == "company"]
            print(
                f"  [{item['_case_id']}] 골드 {len(item['_gold_triples'])}"
                f"  사전 매치 {len(mentions)}종목  회사 {companies}"
            )
        return

    from pipelines.common.config import get_settings

    settings = get_settings()
    results = asyncio.run(run_all(items, args.gold_entities, settings.llm_max_concurrency))

    per_article = []
    for item, predicted, info in results:
        row = {
            "article_id": item["_case_id"],
            "headline": item["title"],
            "category": item["_case"]["category"],
            "matched": match_article(predicted, item["_gold_triples"]),
            "info": info,
            "gold_note": item["_case"]["note"],
            "names": item["_names"],
        }
        if not args.gold_entities and "error" not in info:
            row["entities"] = match_entities(set(info["entity_stock_ids"]), item["_roles"])
        per_article.append(row)

    summary = aggregate(per_article)
    summary["model"] = f"{settings.chat_provider('triples')}:{settings.chat_model('triples')}"
    summary["stage"] = "triples_gold_entities" if args.gold_entities else "triples_full_graph"
    summary["by_category"] = {
        category: aggregate([r for r in per_article if r["category"] == category])
        for category in sorted({r["category"] for r in per_article})
    }
    summary["errors"] = sum(1 for r in per_article if "error" in r["info"])
    summary["rejected_by_evaluator"] = sum(
        r["info"].get("rejected_by_evaluator", 0) for r in per_article
    )
    print_summary(summary, args.gold_entities)

    print("\n문서별:")
    for r in per_article:
        names = r["names"]
        print(f"  [{r['article_id']}] {r['headline'][:50]}")
        entities = r.get("entities")
        if entities and (entities["fp"] or entities["fn"]):
            print(
                f"      엔티티 오탐 {[names[s] for s in entities['fp']]}"
                f"  놓침 {[names[s] for s in entities['fn']]}"
            )
        for p in r["matched"]["predicted"]:
            flags = "".join(f" {key}✗" for key in ("tense", "item") if p.get(f"{key}_ok") is False)
            print(f"      예측 {p['match']:<8} {fmt_triple(names, p)}{flags}")
        for g in r["matched"]["gold"]:
            if g["match"] in ("fn", "optional_miss"):
                print(f"      골드 {g['match']:<8} {fmt_triple(names, g)}  {g.get('note', '')}")

    path = save_run(
        STAGE_DIR,
        summary,
        [{"kind": "article", **{k: v for k, v in r.items() if k != "names"}} for r in per_article],
    )
    print(f"\n기록 → {path}")


if __name__ == "__main__":
    main()
