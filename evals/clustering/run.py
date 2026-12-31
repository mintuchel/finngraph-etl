"""클러스터링 평가 — Mock 시나리오 파일의 기사를 발행 시각순으로 assign_online 에 넣고 사건 라벨과 비교.

gold/<case>/<scenario>.json 하나가 테스트 하나다 (스키마는 dataset.py). 시드(기존 클러스터)는 없다.
IDF 는 gold/idf.json(운영 스냅샷 고정), entities 서브벡터는 파일의 종목 이름이다.
가중치·τ·σ 는 .env 의 NEWS_CLUSTER_* 를 쓰고 CLI 로 덮어쓴다 — τ 스윕에 쓴다.

두 모드:
  --mode pooled   (기본) 전 시나리오 기사를 한 풀에 넣고 경쟁. 시나리오별 지표는 풀 결과에서 그 시나리오 기사 쌍만 센다.
                  다른 시나리오 기사와 묶인 '밖과 섞임'은 이 모드에서만 보인다.
  --mode isolated 시나리오마다 따로 돈다 — 파일 하나가 독립 테스트. 함정 하나하나의 통과/실패가 깨끗하게 읽힌다.

실행: .venv/bin/python -m evals.clustering.run [--mode pooled|isolated] [--threshold 1.0] [--text-weights 1,1,1,1]
       [--time-weights .1,.1,.1] [--sigma-hours 72] [--sweep 0.6:1.6:0.1] [--dry-run]
LLM 은 부르지 않는다.
"""

from __future__ import annotations

import argparse
from collections import Counter
from pathlib import Path
from typing import Any

from evals.clustering.dataset import flatten, load_idf_tables, load_scenarios
from evals.clustering.metrics import cluster_breakdown, evaluate, event_breakdown
from evals.common.report import fmt_prf, save_run
from pipelines.common.config import get_settings
from pipelines.news.clustering.document import build_term_weights
from pipelines.news.clustering.online import assign_online

STAGE_DIR = Path(__file__).resolve().parent
GOLD_DIR = STAGE_DIR / "gold"


def parse_weights(text: str | None, default: tuple[float, ...]) -> tuple[float, ...]:
    if not text:
        return default
    return tuple(float(x) for x in text.split(","))


def run_once(articles, idf_tables, *, threshold, **params):
    """기사 목록(발행순)을 한 풀로 배정. article id → cluster index, article id → {score, features}.

    entities 서브벡터는 운영이 종목 id 로 채우는 자리 — 여기서는 파일의 종목 이름을 같은 모양({키: 1.0})으로 넣는다.
    build_term_weights 가 id 를 int 로 캐스팅하므로 텍스트 필드만 받고 entities 는 직접 채운다.
    """
    documents = []
    for a in articles:
        doc = build_term_weights(a["title"], a["body"], [])
        doc["entities"] = {str(name): 1.0 for name in a["stocks"]}
        documents.append(doc)
    published_ats = [a["published_at"] for a in articles]
    assignments = assign_online(
        documents, published_ats, [], idf_tables, threshold=threshold, **params
    )
    predicted: dict[str, int] = {}
    scores: dict[str, dict[str, Any]] = {}
    for cluster_index, assignment in enumerate(assignments):
        for member, score, features in zip(
            assignment.members, assignment.scores, assignment.features, strict=True
        ):
            predicted[articles[member]["id"]] = cluster_index
            scores[articles[member]["id"]] = {"score": score, "features": features}
    return predicted, scores


def run_mode(mode, scenarios, articles, idf_tables, *, threshold, **params):
    """pooled: 전체 한 풀. isolated: 시나리오마다 따로 돌리고 클러스터 번호를 이어 붙인다."""
    if mode == "pooled":
        return run_once(articles, idf_tables, threshold=threshold, **params)
    predicted, scores, offset = {}, {}, 0
    for s in scenarios:
        subset = flatten([s])
        p, sc = run_once(subset, idf_tables, threshold=threshold, **params)
        predicted.update({k: v + offset for k, v in p.items()})
        scores.update(sc)
        offset += max(p.values(), default=-1) + 1
    return predicted, scores


def print_dataset(scenarios) -> None:
    n_events = sum(len(s["events"]) for s in scenarios)
    n_articles = sum(len(ev["articles"]) for s in scenarios for ev in s["events"])
    print(f"시나리오 {len(scenarios)}개, 사건 {n_events}개, 기사 {n_articles}건")
    by_case: dict[str, list] = {}
    for s in scenarios:
        by_case.setdefault(s["case"], []).append(s)
    for case, ss in sorted(by_case.items()):
        print(
            f"  {case:<40} 시나리오 {len(ss):>2}  사건 {sum(len(s['events']) for s in ss):>2}  기사 {sum(len(ev['articles']) for s in ss for ev in s['events']):>3}"
        )
        for s in ss:
            print(
                f"      {s['id'].split('/')[1]:<40} 사건 {len(s['events'])}  기사 {sum(len(ev['articles']) for ev in s['events']):>2}  {s['title'][:50]}"
            )


def main() -> None:
    settings = get_settings()
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["pooled", "isolated"], default="pooled")
    parser.add_argument("--threshold", type=float, default=settings.cluster_threshold)
    parser.add_argument("--text-weights", default=None, help="title,body,all,entities")
    parser.add_argument("--time-weights", default=None, help="last,mean,first")
    parser.add_argument("--sigma-hours", type=float, default=settings.cluster_time_sigma_hours)
    parser.add_argument("--candidate-days", type=float, default=settings.cluster_candidate_days)
    parser.add_argument("--max-span-days", type=float, default=settings.cluster_max_span_days)
    parser.add_argument(
        "--sweep", default=None, help="τ 스윕 start:stop:step — 요약표만 찍고 기록하지 않는다"
    )
    parser.add_argument("--dry-run", action="store_true", help="시나리오 파일 읽기·검증만")
    args = parser.parse_args()

    scenarios = load_scenarios(GOLD_DIR)
    print_dataset(scenarios)
    if args.dry_run:
        return
    articles = flatten(scenarios)
    idf_tables = load_idf_tables(GOLD_DIR)
    gold = {a["id"]: a["event_id"] for a in articles}
    cases = {a["id"]: a["case"] for a in articles}
    scenario_of = {a["id"]: a["scenario"] for a in articles}
    params = dict(
        text_weights=parse_weights(args.text_weights, settings.cluster_text_weights),
        time_weights=parse_weights(args.time_weights, settings.cluster_time_weights),
        sigma_hours=args.sigma_hours,
        candidate_days=args.candidate_days,
        max_span_days=args.max_span_days,
    )

    if args.sweep:
        start, stop, step = (float(x) for x in args.sweep.split(":"))
        tau = start
        print(f"{'τ':>6} {'P':>7} {'R':>7} {'F1':>7} {'ARI':>7} {'clusters':>9}")
        while tau <= stop + 1e-9:
            predicted, _ = run_mode(
                args.mode, scenarios, articles, idf_tables, threshold=tau, **params
            )
            m = evaluate(predicted, gold)
            pw = m["pairwise"]
            print(
                f"{tau:>6.2f} {pw['precision']:>7.3f} {pw['recall']:>7.3f} {pw['f1']:>7.3f} {m['ari']:>7.3f} {m['predicted']['clusters']:>9}"
            )
            tau += step
        return

    predicted, scores = run_mode(
        args.mode, scenarios, articles, idf_tables, threshold=args.threshold, **params
    )
    metrics_all = evaluate(predicted, gold)
    events = event_breakdown(predicted, gold)
    clusters = cluster_breakdown(predicted, gold)
    cluster_sizes = Counter(predicted.values())

    def subset_metrics(ids: set[str], outside_key) -> dict[str, Any]:
        """ids 안의 쌍만 센다. outside_key(id) 가 다른 기사와 같은 클러스터면 '밖과 섞임'."""
        sub_pred = {k: v for k, v in predicted.items() if k in ids}
        sub_gold = {k: v for k, v in gold.items() if k in ids}
        cross = sum(
            1
            for i in ids
            if any(
                predicted[j] == predicted[i] and outside_key(j) != outside_key(i) for j in predicted
            )
        )
        gold_singletons = [i for i in ids if sum(1 for j in ids if gold[j] == gold[i]) == 1]
        return {
            **evaluate(sub_pred, sub_gold),
            "articles": len(ids),
            "cross_articles": cross,
            "singleton_kept": (
                sum(1 for i in gold_singletons if cluster_sizes[predicted[i]] == 1)
                / len(gold_singletons)
                if gold_singletons
                else None
            ),
        }

    by_scenario = {
        s["id"]: subset_metrics(
            {a["id"] for ev in s["events"] for a in ev["articles"]}, scenario_of.get
        )
        for s in scenarios
    }
    by_case = {
        case: subset_metrics({i for i, c in cases.items() if c == case}, cases.get)
        for case in sorted(set(cases.values()))
    }

    summary = {
        "mode": args.mode,
        "params": {"threshold": args.threshold, **params},
        "all": metrics_all,
        "by_case": by_case,
        "by_scenario": by_scenario,
        "events_split": sum(1 for e in events if e["split"]),
        "clusters_mixed": sum(1 for c in clusters if c["mixed"]),
    }

    def fmt_sub(m, label, width):
        pw = m["pairwise"]
        pw_txt = (
            f"{'(쌍 없음)':<30}"
            if pw["tp"] + pw["fn"] == 0
            else f"P {pw['precision']:.3f} R {pw['recall']:.3f} F1 {pw['f1']:.3f}  "
        )
        extra = f"  밖과 섞임 {m['cross_articles']}건"
        if m["singleton_kept"] is not None:
            extra += f"  싱글턴 유지 {m['singleton_kept']:.0%}"
        return f"  {label:<{width}} 기사 {m['articles']:>2}  {pw_txt}예측 {m['predicted']['clusters']} / 골드 {m['gold']['clusters']}{extra}"

    print()
    print(
        f"mode={args.mode} τ={args.threshold} text={params['text_weights']} time={params['time_weights']} σ={params['sigma_hours']}h"
    )
    print(fmt_prf(f"pairwise (전체 {len(articles)}건)", metrics_all["pairwise"]))
    print(
        f"{'ARI':<28} {metrics_all['ari']:.3f}   예측 클러스터 {metrics_all['predicted']['clusters']}개(싱글턴 {metrics_all['predicted']['singletons']}) / 골드 사건 {metrics_all['gold']['clusters']}개"
    )
    print("\n케이스별 (케이스 안 기사 쌍만):")
    for case, m in by_case.items():
        print(fmt_sub(m, case, 40))
    print("\n시나리오별 (파일 안 기사 쌍만):")
    for sid, m in by_scenario.items():
        print(fmt_sub(m, sid, 72))
    print("\n골드 사건별 분해 (쪼개진 사건):")
    for e in events:
        if e["split"]:
            print(
                f"  {e['event_id']:<28} 기사 {e['articles']}  예측 클러스터 {e['predicted_clusters']}  쪼개짐"
            )
    print("\n예측 클러스터별 (섞인 클러스터):")
    for c in clusters:
        if c["mixed"]:
            print(f"  cluster {c['cluster']:<3} 기사 {c['articles']}  사건 {c['events']}  섞임")
    print("\n기사별 배정 (발행순): score / 피처  — 섞이거나 쪼개진 기사만")
    bad_clusters = {c["cluster"] for c in clusters if c["mixed"]}
    bad_events = {e["event_id"] for e in events if e["split"]}
    for a in articles:
        if predicted[a["id"]] not in bad_clusters and a["event_id"] not in bad_events:
            continue
        s = scores[a["id"]]
        f = s["features"]
        ftxt = " ".join(f"{k}={v:.2f}" for k, v in f.items()) if f else "(새 클러스터)"
        score_txt = "" if s["score"] is None else f"{s['score']:.3f}"
        print(
            f"  {a['id']:>7} {a['published_at']:%m-%d %H:%M} c{predicted[a['id']]:<3} {a['event_id']:<26} "
            f"{score_txt:>6} {ftxt}  | {a['title'][:40]}"
        )

    path = save_run(
        STAGE_DIR,
        summary,
        [
            {
                "kind": "article",
                "id": a["id"],
                "scenario": a["scenario"],
                "event_id": a["event_id"],
                "predicted": predicted[a["id"]],
                **scores[a["id"]],
            }
            for a in articles
        ]
        + [{"kind": "event", **e} for e in events]
        + [{"kind": "cluster", **c} for c in clusters],
    )
    print(f"\n기록 → {path}")


if __name__ == "__main__":
    main()
