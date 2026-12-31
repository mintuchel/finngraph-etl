"""런 파일의 jev 원시 확률로 관련성 필터 임계값을 오프라인 스윕한다 — API 를 다시 부르지 않는다.

실행: .venv/bin/python -m evals.relevance.tune [runs/<file>.json]   (생략하면 가장 최근 런)
운영 `relevance_filter.decide` 와 같은 규칙(`passes`)으로 통과를 다시 정하고, THRESHOLDS 격자
(company_min × gate_min)마다 기업 단계 P/R/F1 을 찍는다. 판정이 없는 기업
(호출 실패, scores 없음)은 임계값과 무관하게 통과하지 않는다.
"""

from __future__ import annotations

import itertools
import json
import sys
from pathlib import Path
from typing import Any

from evals.common.metrics import prf

RUNS = Path(__file__).resolve().parent / "runs"
GATES = ("has_deal", "has_benefit", "has_risk")
AXES = ("company_min", "gate_min")

GRID = {
    "company_min": [0.3, 0.4, 0.5, 0.6, 0.7, 0.8],
    "gate_min": [0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9],
}


def passes(scores: dict[str, float] | None, thresholds: dict[str, float]) -> bool:
    """운영 `decide` 와 같은 결합: is_company ≥ company_min ∧ max(세 게이트) ≥ gate_min."""
    if not scores:
        return False
    return (
        scores["is_company"] >= thresholds["company_min"]
        and max(scores[g] for g in GATES) >= thresholds["gate_min"]
    )


def sweep(
    rows: list[dict[str, Any]], grid: dict[str, list[float]] | None = None
) -> list[tuple[dict[str, float], dict[str, float]]]:
    """격자마다 (임계값, P/R/F1). F1 내림차순, 같으면 precision 내림차순."""
    grid = grid or GRID
    results = []
    for values in itertools.product(*(grid[k] for k in AXES)):
        cfg = dict(zip(AXES, values, strict=True))
        tp = fp = fn = 0
        for r in rows:
            pred = passes(r.get("scores"), cfg)
            gold = r["gold_pass"]
            tp += pred and gold
            fp += pred and not gold
            fn += (not pred) and gold
        results.append((cfg, prf(tp, fp, fn)))
    results.sort(key=lambda x: (-x[1]["f1"], -x[1]["precision"]))
    return results


def _fmt(cfg: dict[str, float], m: dict[str, float]) -> str:
    return (
        f"  company {cfg['company_min']:.1f} · gate {cfg['gate_min']:.1f}  "
        f"P {m['precision']:.3f} R {m['recall']:.3f} F1 {m['f1']:.3f}  (fp {m['fp']} fn {m['fn']})"
    )


def main() -> None:
    path = (
        Path(sys.argv[1])
        if len(sys.argv) > 1
        else max(RUNS.glob("*.json"), key=lambda p: p.stat().st_mtime)
    )
    run = json.loads(path.read_text(encoding="utf-8"))
    rows = [r for r in run["details"] if r["kind"] == "company"]
    if not any(r.get("scores") for r in rows):
        raise SystemExit(f"{path.name}: jev 원시 확률(scores)이 없는 런이다")
    current = run["summary"].get("thresholds")
    print(f"{path.name}: 기업 {len(rows)}개, 런 임계값 {current}")

    results = sweep(rows)
    if current:
        m = next((m for cfg, m in results if cfg == current), None)
        if m:
            print("\n런 임계값:")
            print(_fmt(current, m))
    print("\nF1 상위 8:")
    for cfg, m in results[:8]:
        print(_fmt(cfg, m))
    strict = [x for x in results if x[1]["precision"] >= 0.9]
    strict.sort(key=lambda x: (-x[1]["recall"], -x[1]["precision"]))
    print("\nprecision ≥ 0.9 중 recall 상위 4:")
    for cfg, m in strict[:4]:
        print(_fmt(cfg, m))


if __name__ == "__main__":
    main()
