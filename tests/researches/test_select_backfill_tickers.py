from __future__ import annotations

from contextlib import contextmanager

import pytest

import pipelines.researches.jobs.select_backfill_tickers as job
from pipelines.common.failures import UpstreamDataMissing

TARGETS = {"000660": 2, "005930": 1, "035420": 3}


@pytest.fixture
def wired(monkeypatch):
    @contextmanager
    def fake_connection():
        yield object()

    monkeypatch.setattr(job, "connection", fake_connection)
    monkeypatch.setattr(job, "select_collect_target_ids", lambda conn: TARGETS)
    monkeypatch.setattr(job, "select_stock_ids_with_reports", lambda conn: {1, 99})


def test_picks_only_targets_without_reports(wired):
    assert job.select_backfill_tickers() == [["000660", "035420"]]


def test_all_tickers_picks_every_target_in_chunks(wired):
    assert job.select_backfill_tickers(all_tickers=True, size=2) == [
        ["000660", "005930"],
        ["035420"],
    ]


def test_returns_nothing_when_every_target_has_reports(wired, monkeypatch):
    monkeypatch.setattr(job, "select_stock_ids_with_reports", lambda conn: {1, 2, 3})
    assert job.select_backfill_tickers() == []


def test_fails_without_targets(wired, monkeypatch):
    monkeypatch.setattr(job, "select_collect_target_ids", lambda conn: {})
    with pytest.raises(UpstreamDataMissing, match="stocks_kr_master_sync"):
        job.select_backfill_tickers()
