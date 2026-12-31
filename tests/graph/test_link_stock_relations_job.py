"""link_stock_relations job 단위 테스트. Postgres·Neo4j 는 갈아끼운다."""

from __future__ import annotations

import pytest

from pipelines.graph.jobs import link_stock_relations as job
from tests.graph.helpers import patch_io, recorder

ROW1 = {"id": 11, "subject_stock_id": 1, "relation": "SUPPLIES_TO", "object_stock_id": 2}
ROW2 = {"id": 12, "subject_stock_id": 1, "relation": "SUPPLIES_TO", "object_stock_id": 2}
ROW3 = {"id": 13, "subject_stock_id": 2, "relation": "COMPETES_WITH", "object_stock_id": 3}
PARTNER = {"id": 14, "subject_stock_id": 1, "relation": "PARTNERS_WITH", "object_stock_id": 3}


def _patch(monkeypatch, *, unsynced, merged=None, pg_totals=(0, 0), graph_totals=(0, 0)) -> dict:
    """aggregate_relations 는 받은 키마다 한 행을, upsert_relations 는 merged(없으면 받은 행 수)를
    돌려준다. 돌려주는 dict 는 calls·marked(mark_synced 가 받은 id 목록들)·upserted(간선으로
    넘어간 술어들)·totals_for(synced_totals 가 받은 술어 목록)다."""
    calls = patch_io(monkeypatch, job)
    marked: list[list[int]] = []
    upserted: list[str] = []
    totals_for: list[list[str]] = []

    def aggregate(conn, keys, ids):
        return [{"subject_stock_id": s, "relation": r, "object_stock_id": o} for s, r, o in keys]

    def upsert(tx, rows):
        upserted.extend(row["relation"] for row in rows)
        return len(rows) if merged is None else merged

    def totals(conn, relations):
        totals_for.append(sorted(relations))
        return pg_totals

    def mark(conn, ids):
        marked.append(list(ids))
        return len(ids)

    fakes = {
        "select_unsynced": unsynced,
        "aggregate_relations": aggregate,
        "upsert_relations": upsert,
        "mark_synced": mark,
        "synced_totals": totals,
        "relation_totals": graph_totals,
    }
    for name, result in fakes.items():
        monkeypatch.setattr(job, name, recorder(calls, name, result))
    return {"calls": calls, "marked": marked, "upserted": upserted, "totals_for": totals_for}


def test_marks_only_ids_read_after_graph_commit(monkeypatch):
    seen = _patch(monkeypatch, unsynced=[ROW1, ROW2, ROW3], pg_totals=(2, 3), graph_totals=(2, 3))
    assert job.link_stock_relations() == {
        "unsynced": 3,
        "skipped": 0,
        "keys": 2,
        "merged": 2,
        "marked": 3,
    }
    assert seen["marked"] == [[11, 12, 13]]
    assert seen["calls"].index("commit") < seen["calls"].index("mark_synced")


def test_missing_stock_fails_without_marking(monkeypatch):
    seen = _patch(monkeypatch, unsynced=[ROW1, ROW3], merged=1)
    with pytest.raises(job.GraphOutOfSync):
        job.link_stock_relations()
    assert seen["marked"] == []
    assert "rollback" in seen["calls"] and "commit" not in seen["calls"]


def test_no_unsynced_rows_still_reconciles(monkeypatch):
    seen = _patch(monkeypatch, unsynced=[], pg_totals=(4, 9), graph_totals=(4, 9))
    assert job.link_stock_relations() == {
        "unsynced": 0,
        "skipped": 0,
        "keys": 0,
        "merged": 0,
        "marked": 0,
    }
    assert "upsert_relations" not in seen["calls"] and "relation_totals" in seen["calls"]


def test_reconcile_mismatch_raises_with_rebuild_hint(monkeypatch):
    _patch(monkeypatch, unsynced=[], pg_totals=(0, 0), graph_totals=(4, 9))
    with pytest.raises(job.GraphOutOfSync, match="rebuild=true"):
        job.link_stock_relations()


def test_partner_rows_get_no_edge_but_are_marked_synced(monkeypatch):
    seen = _patch(monkeypatch, unsynced=[ROW1, PARTNER], pg_totals=(1, 1), graph_totals=(1, 1))
    assert job.link_stock_relations() == {
        "unsynced": 2,
        "skipped": 1,
        "keys": 1,
        "merged": 1,
        "marked": 2,
    }
    assert seen["upserted"] == ["SUPPLIES_TO"]
    assert seen["marked"] == [[11, 14]]
    assert seen["totals_for"] == [["ACQUIRES", "COMPETES_WITH", "OWNS_STAKE_IN", "SUPPLIES_TO"]]


def test_only_partner_rows_are_marked_without_touching_the_graph(monkeypatch):
    seen = _patch(monkeypatch, unsynced=[PARTNER])
    assert job.link_stock_relations() == {
        "unsynced": 1,
        "skipped": 1,
        "keys": 0,
        "merged": 0,
        "marked": 1,
    }
    assert "upsert_relations" not in seen["calls"] and seen["marked"] == [[14]]
