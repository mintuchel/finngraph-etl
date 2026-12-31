"""link_event_stocks job 단위 테스트. Postgres·Neo4j 는 갈아끼운다."""

from __future__ import annotations

from pipelines.graph.jobs import link_event_stocks as job
from tests.graph.helpers import patch_io, recorder

LINK = {
    "stock_id": 9000001,
    "cluster_id": 9000001,
    "deal_count": 1,
    "risk_count": 0,
    "benefit_count": 2,
}


def test_link_event_stocks_reports_skipped(monkeypatch):
    calls = patch_io(monkeypatch, job)
    links = [LINK, {**LINK, "cluster_id": 9999999}]
    monkeypatch.setattr(
        job, "select_event_stock_links", recorder(calls, "select_event_stock_links", links)
    )
    monkeypatch.setattr(job, "upsert_links", recorder(calls, "upsert_links", 1))
    monkeypatch.setattr(job, "prune_links", recorder(calls, "prune_links", 0))

    assert job.link_event_stocks() == {
        "links": 2,
        "merged": 1,
        "skipped": 1,
        "pruned": 0,
    }
    assert calls == ["select_event_stock_links", "upsert_links", "prune_links", "commit"]


def test_link_event_stocks_prunes_with_the_run_stamp_it_upserted_with(monkeypatch):
    patch_io(monkeypatch, job)
    stamps: dict[str, object] = {}
    monkeypatch.setattr(job, "select_event_stock_links", lambda conn: [LINK])
    monkeypatch.setattr(
        job, "upsert_links", lambda tx, rows, at: stamps.setdefault("upsert_links", at) and 1
    )
    monkeypatch.setattr(
        job, "prune_links", lambda tx, at: stamps.setdefault("prune_links", at) and 0
    )
    job.link_event_stocks()
    assert len(stamps) == 2 and stamps["upsert_links"] is stamps["prune_links"]
