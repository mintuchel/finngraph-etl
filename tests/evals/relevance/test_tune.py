from __future__ import annotations

import itertools
from types import SimpleNamespace

from evals.relevance.tune import GRID, passes, sweep
from pipelines.news.transformers.filters.relevance_filter import THRESHOLDS, decide


def _answers(sc: dict[str, float]) -> dict:
    return {f"c0_{k}": SimpleNamespace(noul=v) for k, v in sc.items()}


def test_passes_matches_production_decide_at_production_thresholds():
    levels = [0.0, 0.49, 0.5, 0.69, 0.7, 0.9]
    for is_company, event, driver in itertools.product(levels, repeat=3):
        sc = {"is_company": is_company, "has_deal": event, "has_benefit": driver, "has_risk": 0.0}
        prod_company, prod_valid, _ = decide(_answers(sc), 0)
        assert passes(sc, THRESHOLDS) == (prod_company and prod_valid), sc


def test_passes_without_scores_is_false():
    assert passes(None, THRESHOLDS) is False
    assert passes({}, THRESHOLDS) is False


def test_sweep_ranks_by_f1_then_precision_and_includes_the_whole_grid():
    rows = [
        {
            "scores": {"is_company": 0.9, "has_deal": 0.55, "has_benefit": 0.1, "has_risk": 0.1},
            "gold_pass": True,
        },
        {
            "scores": {"is_company": 0.9, "has_deal": 0.45, "has_benefit": 0.1, "has_risk": 0.1},
            "gold_pass": False,
        },
        {"scores": None, "gold_pass": False},
    ]

    results = sweep(rows)

    assert len(results) == len(GRID["company_min"]) * len(GRID["gate_min"])
    best_cfg, best = results[0]
    assert best["f1"] == 1.0
    assert best_cfg["gate_min"] == 0.5
    assert all(m["f1"] <= best["f1"] for _, m in results)


def test_sweep_grid_can_be_overridden():
    rows = [
        {
            "scores": {"is_company": 0.9, "has_deal": 0.1, "has_benefit": 0.1, "has_risk": 0.8},
            "gold_pass": True,
        }
    ]
    grid = {"company_min": [0.5], "gate_min": [0.95, 0.5]}

    results = sweep(rows, grid)

    assert [cfg["gate_min"] for cfg, _ in results] == [0.5, 0.95]
    assert results[0][1]["tp"] == 1 and results[1][1]["fn"] == 1
