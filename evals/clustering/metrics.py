"""클러스터링 평가 지표 — 공통 pairwise/ARI 위에 사건별·클러스터별 분해를 더한다."""

from __future__ import annotations

from collections import Counter, defaultdict
from typing import Any

from evals.common.metrics import adjusted_rand_index, cluster_counts, pairwise_prf


def evaluate(predicted: dict[int, int], gold: dict[int, str]) -> dict[str, Any]:
    return {
        "pairwise": pairwise_prf(predicted, gold),
        "ari": adjusted_rand_index(predicted, gold),
        "predicted": cluster_counts(predicted.values()),
        "gold": cluster_counts(gold.values()),
    }


def event_breakdown(predicted: dict[int, int], gold: dict[int, str]) -> list[dict[str, Any]]:
    """골드 사건마다 예측 클러스터가 몇 개로 갈렸는지."""
    by_event: dict[str, list[int]] = defaultdict(list)
    for article_id, event in gold.items():
        by_event[event].append(article_id)
    rows = []
    for event, ids in sorted(by_event.items()):
        clusters = Counter(predicted[i] for i in ids)
        rows.append(
            {
                "event_id": event,
                "articles": len(ids),
                "predicted_clusters": len(clusters),
                "largest_share": max(clusters.values()) / len(ids),
                "split": len(clusters) > 1,
            }
        )
    return rows


def cluster_breakdown(predicted: dict[int, int], gold: dict[int, str]) -> list[dict[str, Any]]:
    """예측 클러스터마다 골드 사건이 몇 개 섞였는지(순도)."""
    by_cluster: dict[int, list[int]] = defaultdict(list)
    for article_id, cluster in predicted.items():
        by_cluster[cluster].append(article_id)
    rows = []
    for cluster, ids in sorted(by_cluster.items()):
        events = Counter(gold[i] for i in ids)
        rows.append(
            {
                "cluster": cluster,
                "articles": len(ids),
                "events": dict(events),
                "purity": max(events.values()) / len(ids),
                "mixed": len(events) > 1,
            }
        )
    return rows
