"""단계 공통 지표 — 집합 P/R/F1 과 클러스터링 pairwise 지표. 순수 함수만."""

from __future__ import annotations

from collections import Counter
from collections.abc import Hashable, Iterable
from itertools import combinations
from typing import Any


def prf(tp: int, fp: int, fn: int) -> dict[str, float]:
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"tp": tp, "fp": fp, "fn": fn, "precision": precision, "recall": recall, "f1": f1}


def set_prf(predicted: Iterable[Hashable], gold: Iterable[Hashable]) -> dict[str, float]:
    predicted, gold = set(predicted), set(gold)
    return prf(len(predicted & gold), len(predicted - gold), len(gold - predicted))


def micro_prf(pairs: Iterable[tuple[Iterable[Hashable], Iterable[Hashable]]]) -> dict[str, float]:
    """(예측 집합, 골드 집합) 쌍들을 전부 합쳐 센 micro P/R/F1."""
    tp = fp = fn = 0
    for predicted, gold in pairs:
        predicted, gold = set(predicted), set(gold)
        tp += len(predicted & gold)
        fp += len(predicted - gold)
        fn += len(gold - predicted)
    return prf(tp, fp, fn)


def pairwise_prf(predicted: dict[Any, Hashable], gold: dict[Any, Hashable]) -> dict[str, float]:
    """클러스터링 pairwise P/R/F1. 같은 키 집합의 문서 → 라벨 매핑 둘을 받는다.

    문서 쌍마다 '같은 클러스터인가'를 예측·골드에서 비교한다. 골드에서 같은 사건인 쌍이 예측에서도
    같으면 TP, 예측만 같으면 FP(다른 사건을 섞음), 골드만 같으면 FN(같은 사건을 쪼갬).
    """
    keys = sorted(predicted, key=str)
    if set(keys) != set(gold):
        raise ValueError("predicted 와 gold 의 문서 집합이 다릅니다.")
    tp = fp = fn = 0
    for a, b in combinations(keys, 2):
        same_pred = predicted[a] == predicted[b]
        same_gold = gold[a] == gold[b]
        if same_pred and same_gold:
            tp += 1
        elif same_pred:
            fp += 1
        elif same_gold:
            fn += 1
    return prf(tp, fp, fn)


def adjusted_rand_index(predicted: dict[Any, Hashable], gold: dict[Any, Hashable]) -> float:
    """ARI. 우연히 맞는 수준을 0 으로 보정한 일치도. 1 이 완전 일치."""
    keys = list(predicted)
    n = len(keys)
    if n < 2:
        return 1.0
    contingency: Counter[tuple[Hashable, Hashable]] = Counter((predicted[k], gold[k]) for k in keys)
    pred_sizes = Counter(predicted[k] for k in keys)
    gold_sizes = Counter(gold[k] for k in keys)

    def c2(x: int) -> float:
        return x * (x - 1) / 2

    sum_ij = sum(c2(v) for v in contingency.values())
    sum_a = sum(c2(v) for v in pred_sizes.values())
    sum_b = sum(c2(v) for v in gold_sizes.values())
    total = c2(n)
    expected = sum_a * sum_b / total if total else 0.0
    max_index = (sum_a + sum_b) / 2
    if max_index == expected:
        return 1.0
    return (sum_ij - expected) / (max_index - expected)


def cluster_counts(labels: Iterable[Hashable]) -> dict[str, int]:
    sizes = Counter(labels)
    return {"clusters": len(sizes), "singletons": sum(1 for s in sizes.values() if s == 1)}
