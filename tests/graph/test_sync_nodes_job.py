"""sync_nodes job 단위 테스트. Postgres·Neo4j 는 갈아끼우고 부르는 순서만 본다."""

from __future__ import annotations

import pytest

from pipelines.common.failures import UpstreamDataMissing
from pipelines.graph.jobs import sync_nodes as job
from tests.graph.helpers import EVENT, STOCK, patch_io, recorder


def _patch(monkeypatch, *, stocks: list[dict], events: list[dict]) -> list[str]:
    """job 이 부르는 것을 전부 가짜로 바꾸고, 불린 순서대로 이름이 쌓이는 리스트를 돌려준다."""
    calls = patch_io(monkeypatch, job)
    fakes = {
        "ensure_schema": None,
        "wipe": None,
        "reset_synced": 0,
        "select_graph_stocks": stocks,
        "select_graph_events": events,
        "upsert_stocks": lambda tx, rows, at: len(rows),
        "upsert_events": lambda tx, rows, at: len(rows),
        "prune_stocks": lambda tx, at: 0,
        "prune_events": lambda tx, at: 0,
    }
    for name, result in fakes.items():
        monkeypatch.setattr(job, name, recorder(calls, name, result))
    return calls


def test_sync_nodes_upserts_then_prunes_then_commits(monkeypatch):
    calls = _patch(monkeypatch, stocks=[STOCK], events=[EVENT])
    assert job.sync_nodes() == {"stocks": 1, "events": 1, "pruned_stocks": 0, "pruned_events": 0}
    assert calls == [
        "select_graph_stocks",
        "select_graph_events",
        "ensure_schema",
        "upsert_stocks",
        "upsert_events",
        "prune_stocks",
        "prune_events",
        "commit",
    ]


def test_sync_nodes_refuses_to_prune_when_no_stocks(monkeypatch):
    calls = _patch(monkeypatch, stocks=[], events=[EVENT])
    with pytest.raises(UpstreamDataMissing, match="stocks"):
        job.sync_nodes()
    assert "prune_stocks" not in calls and "upsert_stocks" not in calls and "commit" not in calls


def test_sync_nodes_rebuild_wipes_and_refills_in_one_transaction_then_resets_ledger(monkeypatch):
    calls = _patch(monkeypatch, stocks=[STOCK], events=[])
    job.sync_nodes(rebuild=True)
    assert calls == [
        "select_graph_stocks",
        "select_graph_events",
        "ensure_schema",
        "wipe",
        "upsert_stocks",
        "upsert_events",
        "prune_stocks",
        "prune_events",
        "commit",
        "reset_synced",
    ]


def test_sync_nodes_rebuild_refuses_to_wipe_when_no_stocks(monkeypatch):
    calls = _patch(monkeypatch, stocks=[], events=[])
    with pytest.raises(UpstreamDataMissing, match="stocks"):
        job.sync_nodes(rebuild=True)
    assert "wipe" not in calls and "reset_synced" not in calls and "commit" not in calls


def test_sync_nodes_prunes_with_the_run_stamp_it_upserted_with(monkeypatch):
    _patch(monkeypatch, stocks=[STOCK], events=[EVENT])
    stamps: dict[str, object] = {}
    monkeypatch.setattr(
        job, "upsert_stocks", lambda tx, rows, at: stamps.setdefault("upsert_stocks", at) and 1
    )
    monkeypatch.setattr(
        job, "upsert_events", lambda tx, rows, at: stamps.setdefault("upsert_events", at) and 1
    )
    monkeypatch.setattr(
        job, "prune_stocks", lambda tx, at: stamps.setdefault("prune_stocks", at) and 0
    )
    monkeypatch.setattr(
        job, "prune_events", lambda tx, at: stamps.setdefault("prune_events", at) and 0
    )
    job.sync_nodes()
    assert len(stamps) == 4 and len({id(at) for at in stamps.values()}) == 1


def test_sync_nodes_without_rebuild_never_wipes(monkeypatch):
    calls = _patch(monkeypatch, stocks=[STOCK], events=[])
    job.sync_nodes()
    assert "wipe" not in calls and "reset_synced" not in calls
